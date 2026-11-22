package s3

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type queryShape int

const (
	shapeUnknown queryShape = iota
	shapeGetObject
	shapeListPrefix
	shapeHeadObject
)

type queryClassification struct {
	shape  queryShape
	bucket string
	key    string
	prefix string // including the trailing /
}

// Projection ["__meta__"] routes to HeadObject, a Target ending in "/" to
// ListPrefix, anything else to GetObject.
func classifyQuery(q core.Query) (queryClassification, error) {
	if q.Operation != core.OperationSelect {
		return queryClassification{}, core.New(core.INVALID_QUERY, "s3_query_unsupported_operation")
	}

	bucket, key, err := splitTarget(q.Target)
	if err != nil {
		return queryClassification{}, err
	}

	if len(q.Projection) == 1 && q.Projection[0] == "__meta__" {
		return queryClassification{
			shape:  shapeHeadObject,
			bucket: bucket,
			key:    key,
		}, nil
	}

	if strings.HasSuffix(q.Target, "/") {
		return queryClassification{
			shape:  shapeListPrefix,
			bucket: bucket,
			prefix: key,
		}, nil
	}

	return queryClassification{
		shape:  shapeGetObject,
		bucket: bucket,
		key:    key,
	}, nil
}

func (s *S3Adapter) Query(ctx context.Context, conn core.Connection, q core.Query) (core.Result, error) {
	sc, ok := conn.(*s3Connection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "s3_query_foreign_connection")
	}
	if sc.IsClosed() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "s3_query_connection_closed")
	}
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if gerr := s.runGate(ctx, policy.VerbRead, q.Target); gerr != nil {
		return core.Result{}, gerr
	}

	cls, classErr := classifyQuery(q)
	if classErr != nil {
		return core.Result{}, classErr
	}

	// Read ops skip the Gate's encryption and object-lock checks.
	gateOpStr := "get"
	if cls.shape == shapeListPrefix {
		gateOpStr = "list"
	} else if cls.shape == shapeHeadObject {
		gateOpStr = "head"
	}

	_, _, gateErr := s.gateOp(ctx, q.Target, gateOpStr)
	if gateErr != nil {
		return core.Result{}, gateErr
	}

	result, err := s.WrapQuery(ctx, q, func(ctx context.Context) (core.Result, error) {
		switch cls.shape {
		case shapeGetObject:
			return s.getObject(ctx, sc, cls)
		case shapeListPrefix:
			return s.listPrefix(ctx, sc, cls, q)
		case shapeHeadObject:
			return s.headObject(ctx, sc, cls)
		default:
			return core.Result{}, core.New(core.INTERNAL_ERROR, "s3_query_unrouted_shape")
		}
	})
	if err != nil {
		return core.Result{}, err
	}

	s.RecordEgress(EgressOpGet, result.BytesRead)

	return result, nil
}

// Always drains and closes the body so the SDK reuses the connection; Stream, not
// Query, serves bodies. BytesRead is the declared ContentLength, which is what S3 bills.
func (s *S3Adapter) getObject(ctx context.Context, sc *s3Connection, cls queryClassification) (core.Result, error) {
	out, err := sc.client.GetObject(ctx, GetObjectInput{
		Bucket: cls.bucket,
		Key:    cls.key,
	})
	if err != nil {
		return core.Result{}, s.errs.Wrap(err)
	}

	_, drainErr := io.Copy(io.Discard, out.Body)
	closeErr := out.Body.Close()

	if drainErr != nil {
		return core.Result{}, s.errs.Wrap(drainErr)
	}
	if closeErr != nil {
		return core.Result{}, s.errs.Wrap(closeErr)
	}

	return core.Result{
		ResultID:       "s3-get-" + sc.id,
		AdapterID:      s.ID(),
		AdapterVersion: s.version,
		RowCount:       1,
		BytesRead:      out.ContentLength,
	}, nil
}

func (s *S3Adapter) listPrefix(ctx context.Context, sc *s3Connection, cls queryClassification, q core.Query) (core.Result, error) {
	listCap := s.ListCap()

	in := ListObjectsV2Input{
		Bucket:  cls.bucket,
		Prefix:  cls.prefix,
		MaxKeys: int32(listCap),
	}

	if q.Cursor != "" {
		token, decErr := decodeCursorToken(q.Cursor)
		if decErr != nil {
			return core.Result{}, decErr
		}
		in.ContinuationToken = token
	}

	out, err := sc.client.ListObjectsV2(ctx, in)
	if err != nil {
		return core.Result{}, s.errs.Wrap(err)
	}

	// Defensive: the driver should already honour MaxKeys.
	objects := out.Objects
	if len(objects) > listCap {
		objects = objects[:listCap]
	}

	rowCount := int64(len(objects))
	cursor := ""
	truncated := out.IsTruncated

	if out.IsTruncated && out.NextContinuationToken != "" {
		var encErr error
		cursor, encErr = encodeCursorToken(out.NextContinuationToken)
		if encErr != nil {
			return core.Result{}, encErr
		}
	}

	return core.Result{
		ResultID:       "s3-list-" + sc.id,
		AdapterID:      s.ID(),
		AdapterVersion: s.version,
		RowCount:       rowCount,
		BytesRead:      0,
		Cursor:         cursor,
		Truncated:      truncated,
	}, nil
}

func (s *S3Adapter) headObject(ctx context.Context, sc *s3Connection, cls queryClassification) (core.Result, error) {
	_, err := sc.client.HeadObject(ctx, HeadObjectInput{
		Bucket: cls.bucket,
		Key:    cls.key,
	})
	if err != nil {
		return core.Result{}, s.errs.Wrap(err)
	}

	return core.Result{
		ResultID:       "s3-head-" + sc.id,
		AdapterID:      s.ID(),
		AdapterVersion: s.version,
		RowCount:       1,
		BytesRead:      0,
	}, nil
}

type cursorPayload struct {
	NextToken string `json:"next_token"`
}

func encodeCursorToken(token string) (string, error) {
	payload := cursorPayload{NextToken: token}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", core.Wrap(core.INTERNAL_ERROR, err)
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

func decodeCursorToken(cursor string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(cursor)
	if err != nil {
		return "", core.New(core.INVALID_QUERY, "s3_query_invalid_cursor")
	}
	var payload cursorPayload
	if jerr := json.Unmarshal(raw, &payload); jerr != nil {
		return "", core.New(core.INVALID_QUERY, "s3_query_invalid_cursor")
	}
	return payload.NextToken, nil
}
