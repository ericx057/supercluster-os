package federation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

// joinedColumnSeparator joins a right-leg source and column into `<source>__<column>`.
const joinedColumnSeparator = "__"

// merge hash-equi-joins on one link or unions without one; past maxJoinedRows it
// fails with RESULT_TOO_LARGE.
func merge(legs []legRows, links []catalog.EntityLink, maxJoinedRows int) ([]FederatedRecord, string, error) {
	if maxJoinedRows <= 0 {
		return nil, "", core.New(core.INVALID_QUERY, "merge: bound unset")
	}
	var recs []FederatedRecord
	switch len(links) {
	case 0:
		total := 0
		for _, lr := range legs {
			total += len(lr.Rows)
		}
		if total > maxJoinedRows {
			return nil, "", core.New(core.RESULT_TOO_LARGE, "merge: union exceeds bound")
		}
		for _, lr := range legs {
			for _, row := range lr.Rows {
				rec := toRecord(row)
				if len(legs) > 1 {
					rec.Origin = RecordOrigin{Source: lr.Source, Object: lr.Object}
				}
				recs = append(recs, rec)
			}
		}
	case 1:
		var err error
		recs, err = equiJoin(legs, links[0], maxJoinedRows)
		if err != nil {
			return nil, "", err
		}
	default:
		return nil, "", core.New(core.INVALID_QUERY, "merge: multi-link join unsupported")
	}

	sorted, sha, err := canonicalize(recs)
	if err != nil {
		return nil, "", err
	}
	return sorted, sha, nil
}

// Left/right identity comes from the link, never from leg position or size.
func equiJoin(legs []legRows, link catalog.EntityLink, maxJoinedRows int) ([]FederatedRecord, error) {
	leftIdx, rightIdx := -1, -1
	for i, lr := range legs {
		switch lr.Source {
		case link.LeftSource:
			leftIdx = i
		case link.RightSource:
			rightIdx = i
		default:
			return nil, core.New(core.INVALID_QUERY, "merge: leg "+lr.Source+" not joined by link "+link.Name)
		}
	}
	if leftIdx == -1 || rightIdx == -1 || leftIdx == rightIdx {
		return nil, core.New(core.INVALID_QUERY, "merge: link "+link.Name+" legs missing or self-joined")
	}
	left, right := legs[leftIdx], legs[rightIdx]

	// Hash the smaller side for O(n+m); emit is always left-fields-first.
	build, probe := left, right
	buildField, probeField := link.LeftField, link.RightField
	if len(right.Rows) < len(left.Rows) {
		build, probe = right, left
		buildField, probeField = link.RightField, link.LeftField
	}
	table := make(map[string][]result.Row, len(build.Rows))
	for _, row := range build.Rows {
		if key, ok := fieldValue(row, buildField); ok {
			table[key] = append(table[key], row)
		}
	}

	var out []FederatedRecord
	for _, probeRow := range probe.Rows {
		key, ok := fieldValue(probeRow, probeField)
		if !ok {
			continue // no key, no match — null never joins
		}
		for _, buildRow := range table[key] {
			leftRow, rightRow := probeRow, buildRow
			if build.Source == link.LeftSource {
				leftRow, rightRow = buildRow, probeRow
			}
			if len(out) >= maxJoinedRows {
				return nil, core.New(core.RESULT_TOO_LARGE, "merge: join exceeds bound")
			}
			rec, err := joinRecord(leftRow, rightRow, link.RightSource)
			if err != nil {
				return nil, err
			}
			out = append(out, rec)
		}
	}
	return out, nil
}

// joinRecord: `<rightSource>__<column>` is always the right leg's column and every
// other key is the left leg's. A left column under that prefix is refused, not escaped.
func joinRecord(left, right result.Row, rightSource string) (FederatedRecord, error) {
	prefix := rightSource + joinedColumnSeparator
	for _, col := range left.Columns {
		if strings.HasPrefix(col.Name, prefix) {
			// Names the COLUMN, never a value: the column name is part of
			// the caller's own projection, the value is the data.
			return FederatedRecord{}, core.New(core.INVALID_QUERY,
				"merge: left leg carries a column named "+col.Name+", a name this join reserves for the right leg "+rightSource)
		}
	}
	rec := toRecord(left)
	for _, col := range right.Columns {
		if col.Value.IsNull {
			continue
		}
		rec.Fields[prefix+col.Name] = renderValue(col)
	}
	return rec, nil
}

// canonicalize sorts records by canonical JSON and hashes them, independent of
// map iteration; this is the ContentSHA the audit seals.
func canonicalize(recs []FederatedRecord) ([]FederatedRecord, string, error) {
	blobs := make([]string, len(recs))
	for i, r := range recs {
		// An attributed row hashes with its origin; a bare one hashes exactly as it always did.
		var v any = r.Fields
		if r.Origin != (RecordOrigin{}) {
			v = struct {
				Fields map[string]string `json:"fields"`
				Origin RecordOrigin      `json:"origin"`
			}{r.Fields, r.Origin}
		}
		b, err := json.Marshal(v)
		if err != nil {
			return nil, "", core.New(core.INTERNAL_ERROR, "merge: canonical encode failed")
		}
		blobs[i] = string(b)
	}
	idx := make([]int, len(recs))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool { return blobs[idx[a]] < blobs[idx[b]] })

	sorted := make([]FederatedRecord, len(recs))
	parts := make([]string, len(recs))
	for i, j := range idx {
		sorted[i], parts[i] = recs[j], blobs[j]
	}
	sum := sha256.Sum256([]byte("[" + strings.Join(parts, ",") + "]"))
	return sorted, hex.EncodeToString(sum[:]), nil
}

// toRecord omits null columns: an absent key means null.
func toRecord(row result.Row) FederatedRecord {
	fields := make(map[string]string, len(row.Columns))
	for _, col := range row.Columns {
		if col.Value.IsNull {
			continue
		}
		fields[col.Name] = renderValue(col)
	}
	return FederatedRecord{Fields: fields}
}

func fieldValue(row result.Row, name string) (string, bool) {
	for _, col := range row.Columns {
		if col.Name == name && !col.Value.IsNull {
			return renderValue(col), true
		}
	}
	return "", false
}

func renderValue(col result.Column) string {
	switch col.Kind {
	case result.KindInt64:
		return strconv.FormatInt(col.Value.Int64Val, 10)
	case result.KindFloat64:
		return strconv.FormatFloat(col.Value.Float64Val, 'g', -1, 64)
	case result.KindBool:
		return strconv.FormatBool(col.Value.BoolVal)
	case result.KindBytes:
		return string(col.Value.BytesVal)
	case result.KindTime:
		return col.Value.TimeVal.UTC().Format(time.RFC3339Nano)
	default:
		return col.Value.StringVal
	}
}
