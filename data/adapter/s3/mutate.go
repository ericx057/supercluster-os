package s3

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// Every other String entry becomes x-amz-meta-* object metadata.
const (
	mutateKeyBody        = "__body__"
	mutateKeyContentType = "__content_type__"
	mutateKeyTags        = "__tags__"
	mutateKeyCopySource  = "__copy_source__"
)

type mutateOp int

const (
	mutateOpUnknown mutateOp = iota
	mutateOpPut
	mutateOpDelete
	mutateOpCopy
)

type mutateClassification struct {
	op         mutateOp
	bucket     string
	key        string
	copySource string
}

func classifyMutation(m core.Mutation) (mutateClassification, error) {
	if m.Verb == core.MutationVerbUnspecified {
		return mutateClassification{}, core.New(core.INVALID_QUERY, "s3_mutate_unsupported_verb")
	}

	bucket, key, err := splitTarget(m.Target)
	if err != nil {
		return mutateClassification{}, err
	}

	copyRaw, hasCopy := readStringRecord(m.Record, mutateKeyCopySource)
	if hasCopy {
		switch m.Verb {
		case core.MutationVerbInsert, core.MutationVerbUpsert:
			return mutateClassification{
				op:         mutateOpCopy,
				bucket:     bucket,
				key:        key,
				copySource: copyRaw,
			}, nil
		default:
			return mutateClassification{}, core.New(core.INVALID_QUERY, "s3_mutate_copy_invalid_verb")
		}
	}

	switch m.Verb {
	case core.MutationVerbInsert, core.MutationVerbUpdate, core.MutationVerbUpsert:
		return mutateClassification{op: mutateOpPut, bucket: bucket, key: key}, nil
	case core.MutationVerbDelete:
		return mutateClassification{op: mutateOpDelete, bucket: bucket, key: key}, nil
	default:
		return mutateClassification{}, core.New(core.INVALID_QUERY, "s3_mutate_unsupported_verb")
	}
}

func readBytesRecord(rec map[string]core.FilterValue, key string) ([]byte, bool) {
	v, ok := rec[key]
	if !ok {
		return nil, false
	}
	if v.Kind() != core.FilterKindBytes {
		return nil, false
	}
	raw, ok := core.UnwrapPlaintext(v)
	if !ok {
		return nil, false
	}
	b, ok := raw.([]byte)
	if !ok {
		return nil, false
	}
	return b, true
}

func readStringRecord(rec map[string]core.FilterValue, key string) (string, bool) {
	v, ok := rec[key]
	if !ok {
		return "", false
	}
	if v.Kind() != core.FilterKindString {
		return "", false
	}
	raw, ok := core.UnwrapPlaintext(v)
	if !ok {
		return "", false
	}
	s, ok := raw.(string)
	if !ok {
		return "", false
	}
	return s, true
}

func parseTagsCSV(csv string) (map[string]string, error) {
	csv = strings.TrimSpace(csv)
	if csv == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(csv, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		eq := strings.IndexByte(pair, '=')
		if eq <= 0 {
			return nil, core.New(core.INVALID_QUERY, "s3_mutate_tags_malformed")
		}
		k := strings.TrimSpace(pair[:eq])
		v := strings.TrimSpace(pair[eq+1:])
		if k == "" {
			return nil, core.New(core.INVALID_QUERY, "s3_mutate_tags_malformed")
		}
		out[k] = v
	}
	return out, nil
}

func extractMetadata(rec map[string]core.FilterValue) map[string]string {
	if len(rec) == 0 {
		return nil
	}
	keys := make([]string, 0, len(rec))
	for k := range rec {
		if strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__") {
			continue
		}
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		return nil
	}
	sort.Strings(keys)
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		v := rec[k]
		if v.Kind() != core.FilterKindString {
			continue
		}
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			continue
		}
		s, ok := raw.(string)
		if !ok {
			continue
		}
		out[k] = s
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func splitCopySource(src string) (string, string, error) {
	if src == "" {
		return "", "", core.New(core.INVALID_QUERY, "s3_mutate_copy_source_empty")
	}
	bucket, key, err := splitTarget(src)
	if err != nil {
		return "", "", core.New(core.INVALID_QUERY, "s3_mutate_copy_source_invalid")
	}
	return bucket, key, nil
}

// Bucket, key and body bytes are never echoed; errors carry s3_mutate_* tokens only.
func (s *S3Adapter) Mutate(ctx context.Context, conn core.Connection, m core.Mutation) (core.Result, error) {
	sc, ok := conn.(*s3Connection)
	if !ok {
		return core.Result{}, core.New(core.INVALID_QUERY, "s3_mutate_foreign_connection")
	}
	if sc.IsClosed() {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "s3_mutate_connection_closed")
	}
	if err := ctx.Err(); err != nil {
		return core.Result{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}

	c, err := classifyMutation(m)
	if err != nil {
		return core.Result{}, err
	}

	switch c.op {
	case mutateOpPut:
		if m.Verb == core.MutationVerbUpdate && m.ExpectedVersion == 0 {
			return core.Result{}, core.New(core.INVALID_QUERY, "s3_mutate_update_requires_expected_version")
		}
		if (m.Verb == core.MutationVerbInsert || m.Verb == core.MutationVerbUpdate) && m.IdempotencyKey == "" {
			return core.Result{}, core.New(core.INVALID_QUERY, "s3_mutate_idempotency_key_required")
		}
	case mutateOpCopy:
		if (m.Verb == core.MutationVerbInsert) && m.IdempotencyKey == "" {
			return core.Result{}, core.New(core.INVALID_QUERY, "s3_mutate_idempotency_key_required")
		}
	}

	gateLabel := "put"
	switch c.op {
	case mutateOpDelete:
		gateLabel = "delete"
	case mutateOpCopy:
		gateLabel = "copy"
	}
	verb := policy.VerbWrite
	if c.op == mutateOpDelete {
		verb = policy.VerbDelete
	}
	if gerr := s.runGate(ctx, verb, m.Target); gerr != nil {
		return core.Result{}, gerr
	}
	if _, _, err := s.gateOp(ctx, m.Target, gateLabel); err != nil {
		return core.Result{}, err
	}
	if c.op == mutateOpCopy {
		if gerr := s.runGate(ctx, policy.VerbRead, c.copySource); gerr != nil {
			return core.Result{}, gerr
		}
		if _, _, err := s.gateOp(ctx, c.copySource, "get"); err != nil {
			return core.Result{}, err
		}
	}

	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return core.Result{}, core.New(core.SOURCE_UNAVAILABLE, "s3_mutate_no_client")
	}

	res, err := s.WrapMutate(ctx, m, func(ctx context.Context) (core.Result, error) {
		switch c.op {
		case mutateOpPut:
			return s.putObject(ctx, client, m, c)
		case mutateOpDelete:
			return s.deleteObject(ctx, client, m, c)
		case mutateOpCopy:
			return s.copyObject(ctx, client, m, c)
		default:
			return core.Result{}, core.New(core.INVALID_QUERY, "s3_mutate_unsupported_verb")
		}
	})
	return res, err
}

func (s *S3Adapter) putObject(ctx context.Context, client Client, m core.Mutation, c mutateClassification) (core.Result, error) {
	body, hasBody := readBytesRecord(m.Record, mutateKeyBody)
	if !hasBody {
		return core.Result{}, core.New(core.INVALID_QUERY, "s3_mutate_missing_body")
	}

	contentType, hasCT := readStringRecord(m.Record, mutateKeyContentType)
	if !hasCT || contentType == "" {
		contentType = "application/octet-stream"
	}

	var tags map[string]string
	if tagsCSV, hasTags := readStringRecord(m.Record, mutateKeyTags); hasTags {
		parsed, err := parseTagsCSV(tagsCSV)
		if err != nil {
			return core.Result{}, err
		}
		tags = parsed
	}

	metadata := extractMetadata(m.Record)

	in := PutObjectInput{
		Bucket:        c.bucket,
		Key:           c.key,
		Body:          bytes.NewReader(body),
		ContentLength: int64(len(body)),
		ContentType:   contentType,
		Metadata:      metadata,
		Tags:          tags,
	}

	switch m.Verb {
	case core.MutationVerbInsert:
		star := "*"
		in.IfNoneMatch = &star
	case core.MutationVerbUpdate:
		in.IfMatch = strconv.FormatInt(m.ExpectedVersion, 10)
	}

	// The encryption policy is authoritative; the caller cannot weaken it.
	coerced, err := s.Coercer().CoercePut(in)
	if err != nil {
		return core.Result{}, err
	}

	_, err = client.PutObject(ctx, coerced)
	if err != nil {
		return core.Result{}, s.errs.Wrap(err)
	}

	s.RecordEgress(EgressOpPut, int64(len(body)))
	return core.Result{
		AdapterID:      "s3",
		AdapterVersion: s.Version(),
		RowCount:       1,
		BytesRead:      int64(len(body)),
	}, nil
}

// NoSuchKey is success with RowCount=0: S3 delete is idempotent.
func (s *S3Adapter) deleteObject(ctx context.Context, client Client, m core.Mutation, c mutateClassification) (core.Result, error) {
	_, err := client.DeleteObject(ctx, DeleteObjectInput{
		Bucket: c.bucket,
		Key:    c.key,
	})
	if err != nil {
		if errors.Is(err, ErrNoSuchKey) {
			return core.Result{
				AdapterID:      "s3",
				AdapterVersion: s.Version(),
				RowCount:       0,
			}, nil
		}
		return core.Result{}, s.errs.Wrap(err)
	}
	s.RecordEgress(EgressOpDelete, 0)
	return core.Result{
		AdapterID:      "s3",
		AdapterVersion: s.Version(),
		RowCount:       1,
	}, nil
}

// The CopyObject response carries no source size, so bytes read stay 0.
func (s *S3Adapter) copyObject(ctx context.Context, client Client, m core.Mutation, c mutateClassification) (core.Result, error) {
	srcBucket, srcKey, err := splitCopySource(c.copySource)
	if err != nil {
		return core.Result{}, err
	}

	in := CopyObjectInput{
		SourceBucket: srcBucket,
		SourceKey:    srcKey,
		DestBucket:   c.bucket,
		DestKey:      c.key,
	}

	coerced, err := s.Coercer().CoerceCopy(in)
	if err != nil {
		return core.Result{}, err
	}

	_, err = client.CopyObject(ctx, coerced)
	if err != nil {
		return core.Result{}, s.errs.Wrap(err)
	}
	s.RecordEgress(EgressOpCopy, 0)
	return core.Result{
		AdapterID:      "s3",
		AdapterVersion: s.Version(),
		RowCount:       1,
	}, nil
}
