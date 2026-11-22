package sdkwire_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func equalFilterValue(t *testing.T, label string, a, b core.FilterValue) {
	t.Helper()
	if a.Kind() != b.Kind() {
		t.Errorf("%s: kind mismatch: a=%s b=%s", label, a.Kind(), b.Kind())
		return
	}
	av, aok := core.UnwrapPlaintext(a)
	bv, bok := core.UnwrapPlaintext(b)
	if aok != bok {
		t.Errorf("%s: unwrap-presence mismatch: a=%v b=%v", label, aok, bok)
		return
	}
	if !aok {
		return
	}
	switch a.Kind() {
	case core.FilterKindBytes:
		ab, okA := av.([]byte)
		bb, okB := bv.([]byte)
		if !okA || !okB {
			t.Errorf("%s: bytes type assertion failed: aT=%T bT=%T", label, av, bv)
			return
		}
		if !bytes.Equal(ab, bb) {
			t.Errorf("%s: bytes mismatch: a=%x b=%x", label, ab, bb)
		}
	case core.FilterKindTime:
		at, okA := av.(time.Time)
		bt, okB := bv.(time.Time)
		if !okA || !okB {
			t.Errorf("%s: time type assertion failed: aT=%T bT=%T", label, av, bv)
			return
		}
		if !at.Equal(bt) {
			t.Errorf("%s: time mismatch: a=%s b=%s", label, at, bt)
		}
	default:
		if av != bv {
			t.Errorf("%s: value mismatch: a=%v b=%v", label, av, bv)
		}
	}
}

func equalFilterNode(t *testing.T, label string, a, b core.FilterNode) {
	t.Helper()
	if a.Op != b.Op {
		t.Errorf("%s: op mismatch: a=%s b=%s", label, a.Op, b.Op)
	}
	if a.Field != b.Field {
		t.Errorf("%s: field mismatch: a=%q b=%q", label, a.Field, b.Field)
	}
	if len(a.Values) != len(b.Values) {
		t.Errorf("%s: value count mismatch: a=%d b=%d", label, len(a.Values), len(b.Values))
		return
	}
	for i := range a.Values {
		equalFilterValue(t, label+".values["+itoaInt(i)+"]", a.Values[i], b.Values[i])
	}
	if len(a.Children) != len(b.Children) {
		t.Errorf("%s: child count mismatch: a=%d b=%d", label, len(a.Children), len(b.Children))
		return
	}
	for i := range a.Children {
		equalFilterNode(t, label+".children["+itoaInt(i)+"]", a.Children[i], b.Children[i])
	}
}

func equalFilterDoc(t *testing.T, label string, a, b core.FilterDoc) {
	t.Helper()
	equalFilterNode(t, label+".root", a.Root, b.Root)
}

func equalParameters(t *testing.T, label string, a, b map[string]core.FilterValue) {
	t.Helper()
	if len(a) != len(b) {
		t.Errorf("%s: parameter count mismatch: a=%d b=%d", label, len(a), len(b))
		return
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok {
			t.Errorf("%s: missing key in b: %q", label, k)
			continue
		}
		equalFilterValue(t, label+"["+k+"]", av, bv)
	}
}

func equalRecord(t *testing.T, label string, a, b map[string]core.FilterValue) {
	t.Helper()
	equalParameters(t, label, a, b)
}

func equalSortClauses(t *testing.T, label string, a, b []core.SortClause) {
	t.Helper()
	if len(a) != len(b) {
		t.Errorf("%s: order_by length mismatch: a=%d b=%d", label, len(a), len(b))
		return
	}
	for i := range a {
		if a[i].Field != b[i].Field {
			t.Errorf("%s[%d].field mismatch: a=%q b=%q", label, i, a[i].Field, b[i].Field)
		}
		if a[i].Direction != b[i].Direction {
			t.Errorf("%s[%d].direction mismatch: a=%s b=%s", label, i, a[i].Direction, b[i].Direction)
		}
	}
}

func equalStringSlice(t *testing.T, label string, a, b []string) {
	t.Helper()
	if len(a) != len(b) {
		t.Errorf("%s: length mismatch: a=%d b=%d", label, len(a), len(b))
		return
	}
	for i := range a {
		if a[i] != b[i] {
			t.Errorf("%s[%d]: mismatch: a=%q b=%q", label, i, a[i], b[i])
		}
	}
}

func equalQuery(t *testing.T, label string, a, b core.Query) {
	t.Helper()
	if a.Source != b.Source {
		t.Errorf("%s.source mismatch: a=%q b=%q", label, a.Source, b.Source)
	}
	if a.Operation != b.Operation {
		t.Errorf("%s.operation mismatch: a=%s b=%s", label, a.Operation, b.Operation)
	}
	if a.Target != b.Target {
		t.Errorf("%s.target mismatch: a=%q b=%q", label, a.Target, b.Target)
	}
	equalFilterDoc(t, label+".filter", a.Filter, b.Filter)
	equalStringSlice(t, label+".projection", a.Projection, b.Projection)
	equalSortClauses(t, label+".order_by", a.OrderBy, b.OrderBy)
	if a.Limit != b.Limit {
		t.Errorf("%s.limit mismatch: a=%d b=%d", label, a.Limit, b.Limit)
	}
	if a.Offset != b.Offset {
		t.Errorf("%s.offset mismatch: a=%d b=%d", label, a.Offset, b.Offset)
	}
	if a.Cursor != b.Cursor {
		t.Errorf("%s.cursor mismatch: a=%q b=%q", label, a.Cursor, b.Cursor)
	}
	equalParameters(t, label+".parameters", a.Parameters, b.Parameters)
	if a.Deadline != b.Deadline {
		t.Errorf("%s.deadline mismatch: a=%s b=%s", label, a.Deadline, b.Deadline)
	}
	if a.Consistency != b.Consistency {
		t.Errorf("%s.consistency mismatch: a=%s b=%s", label, a.Consistency, b.Consistency)
	}
}

func equalMutation(t *testing.T, label string, a, b core.Mutation) {
	t.Helper()
	if a.Source != b.Source {
		t.Errorf("%s.source mismatch: a=%q b=%q", label, a.Source, b.Source)
	}
	if a.Verb != b.Verb {
		t.Errorf("%s.verb mismatch: a=%s b=%s", label, a.Verb, b.Verb)
	}
	if a.Target != b.Target {
		t.Errorf("%s.target mismatch: a=%q b=%q", label, a.Target, b.Target)
	}
	equalRecord(t, label+".record", a.Record, b.Record)
	if a.IdempotencyKey != b.IdempotencyKey {
		t.Errorf("%s.idempotency_key mismatch: a=%q b=%q", label, a.IdempotencyKey, b.IdempotencyKey)
	}
	equalFilterDoc(t, label+".conditions", a.Conditions, b.Conditions)
	if a.ExpectedVersion != b.ExpectedVersion {
		t.Errorf("%s.expected_version mismatch: a=%d b=%d", label, a.ExpectedVersion, b.ExpectedVersion)
	}
	if a.Deadline != b.Deadline {
		t.Errorf("%s.deadline mismatch: a=%s b=%s", label, a.Deadline, b.Deadline)
	}
}

func equalResult(t *testing.T, label string, a, b core.Result) {
	t.Helper()
	if a.ResultID != b.ResultID {
		t.Errorf("%s.result_id mismatch: a=%q b=%q", label, a.ResultID, b.ResultID)
	}
	if a.AdapterID != b.AdapterID {
		t.Errorf("%s.adapter_id mismatch: a=%q b=%q", label, a.AdapterID, b.AdapterID)
	}
	if a.AdapterVersion != b.AdapterVersion {
		t.Errorf("%s.adapter_version mismatch: a=%q b=%q", label, a.AdapterVersion, b.AdapterVersion)
	}
	if a.RowCount != b.RowCount {
		t.Errorf("%s.row_count mismatch: a=%d b=%d", label, a.RowCount, b.RowCount)
	}
	if a.BytesRead != b.BytesRead {
		t.Errorf("%s.bytes_read mismatch: a=%d b=%d", label, a.BytesRead, b.BytesRead)
	}
	if a.ContentSHA256 != b.ContentSHA256 {
		t.Errorf("%s.content_sha256 mismatch: a=%q b=%q", label, a.ContentSHA256, b.ContentSHA256)
	}
	if a.Cursor != b.Cursor {
		t.Errorf("%s.cursor mismatch: a=%q b=%q", label, a.Cursor, b.Cursor)
	}
	if a.Truncated != b.Truncated {
		t.Errorf("%s.truncated mismatch: a=%v b=%v", label, a.Truncated, b.Truncated)
	}
	if a.Redacted != b.Redacted {
		t.Errorf("%s.redacted mismatch: a=%v b=%v", label, a.Redacted, b.Redacted)
	}
	equalStringSlice(t, label+".redacted_columns", a.RedactedColumns, b.RedactedColumns)
	if a.Consistency != b.Consistency {
		t.Errorf("%s.consistency mismatch: a=%s b=%s", label, a.Consistency, b.Consistency)
	}
}

func equalSchema(t *testing.T, label string, a, b core.Schema) {
	t.Helper()
	if a.TenantID != b.TenantID {
		t.Errorf("%s.tenant_id mismatch: a=%q b=%q", label, a.TenantID, b.TenantID)
	}
	if a.SourceID != b.SourceID {
		t.Errorf("%s.source_id mismatch: a=%q b=%q", label, a.SourceID, b.SourceID)
	}
	if a.AdapterID != b.AdapterID {
		t.Errorf("%s.adapter_id mismatch: a=%q b=%q", label, a.AdapterID, b.AdapterID)
	}
	if a.AdapterVersion != b.AdapterVersion {
		t.Errorf("%s.adapter_version mismatch: a=%q b=%q", label, a.AdapterVersion, b.AdapterVersion)
	}
	if a.SchemaVersion != b.SchemaVersion {
		t.Errorf("%s.schema_version mismatch: a=%d b=%d", label, a.SchemaVersion, b.SchemaVersion)
	}
	if !a.RefreshedAt.Equal(b.RefreshedAt) {
		t.Errorf("%s.refreshed_at mismatch: a=%s b=%s", label, a.RefreshedAt, b.RefreshedAt)
	}
	if a.RefreshedAt.Nanosecond() != b.RefreshedAt.Nanosecond() {
		t.Errorf("%s.refreshed_at.nanosecond mismatch: a=%d b=%d",
			label, a.RefreshedAt.Nanosecond(), b.RefreshedAt.Nanosecond())
	}
	if len(a.Objects) != len(b.Objects) {
		t.Errorf("%s.objects length mismatch: a=%d b=%d", label, len(a.Objects), len(b.Objects))
		return
	}
	for i := range a.Objects {
		ao, bo := a.Objects[i], b.Objects[i]
		if ao.Name != bo.Name {
			t.Errorf("%s.objects[%d].name mismatch: a=%q b=%q", label, i, ao.Name, bo.Name)
		}
		if ao.Kind != bo.Kind {
			t.Errorf("%s.objects[%d].kind mismatch: a=%q b=%q", label, i, ao.Kind, bo.Kind)
		}
		if len(ao.Columns) != len(bo.Columns) {
			t.Errorf("%s.objects[%d].columns length mismatch: a=%d b=%d",
				label, i, len(ao.Columns), len(bo.Columns))
			continue
		}
		for j := range ao.Columns {
			ac, bc := ao.Columns[j], bo.Columns[j]
			if ac.Name != bc.Name {
				t.Errorf("%s.objects[%d].columns[%d].name mismatch: a=%q b=%q",
					label, i, j, ac.Name, bc.Name)
			}
			if ac.DataType != bc.DataType {
				t.Errorf("%s.objects[%d].columns[%d].data_type mismatch: a=%q b=%q",
					label, i, j, ac.DataType, bc.DataType)
			}
			if ac.Nullable != bc.Nullable {
				t.Errorf("%s.objects[%d].columns[%d].nullable mismatch: a=%v b=%v",
					label, i, j, ac.Nullable, bc.Nullable)
			}
		}
	}
}

func itoaInt(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
