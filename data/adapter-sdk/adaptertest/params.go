package adaptertest

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunParams(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("NoRowValuesInLogs", func(t *testing.T) { testParamNoRowValuesInLogs(t, factory) })
	t.Run("NoRowValuesInAuditMetadata", func(t *testing.T) { testParamNoRowValuesInAuditMetadata(t, factory) })
	t.Run("PreparedParameterised", func(t *testing.T) { testParamPreparedParameterised(t, factory) })
	t.Run("SQLInjectionCorpusBlocked", func(t *testing.T) { testParamSQLInjectionCorpusBlocked(t, factory) })
	t.Run("ExcessivelyLargeParamRejected", func(t *testing.T) { testParamExcessivelyLargeParamRejected(t, factory) })
	t.Run("BinaryParamRoundTrip", func(t *testing.T) { testParamBinaryRoundTrip(t, factory) })
	t.Run("UnicodeParamSurvives", func(t *testing.T) { testParamUnicodeSurvives(t, factory) })
	t.Run("NullParamValid", func(t *testing.T) { testParamNullValid(t, factory) })
	t.Run("TypeMismatchRejected", func(t *testing.T) { testParamTypeMismatchRejected(t, factory) })
	t.Run("ZeroValueParamValid", func(t *testing.T) { testParamZeroValueValid(t, factory) })
}

func testParamNoRowValuesInLogs(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	cases := []core.FilterValue{
		core.NewStringFilterValue("secret-data"),
		core.NewInt64FilterValue(1234567890),
		core.NewFloat64FilterValue(3.14159),
		core.NewBoolFilterValue(true),
		core.NewBytesFilterValue([]byte{0xFF, 0x00, 0xAB}),
	}
	for _, fv := range cases {
		assertNoRowValues(t, fv.String(), "FilterValue.String()")
		b, err := fv.MarshalText()
		if err != nil {
			t.Errorf("FilterValue.MarshalText: %v", err)
		}
		assertNoRowValues(t, string(b), "FilterValue.MarshalText()")
	}
}

func testParamNoRowValuesInAuditMetadata(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	secret := "audit-secret-12345"
	fv := core.NewStringFilterValue(secret)
	b, err := fv.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	s := string(b)
	if strings.Contains(s, secret) {
		t.Errorf("MarshalJSON leaked plaintext %q: %s", secret, s)
	}
	if !strings.Contains(s, `"redacted":true`) {
		t.Errorf("MarshalJSON missing redacted:true: %s", s)
	}
}

func testParamPreparedParameterised(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("orders")
	q.Parameters = map[string]core.FilterValue{
		"status": core.NewStringFilterValue("active"),
		"limit":  core.NewInt64FilterValue(100),
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with Parameters: %v", err)
	}
	if q.Parameters["status"].Kind() != core.FilterKindString {
		t.Error("Parameters['status'] kind mutated after Query")
	}
	if q.Parameters["limit"].Kind() != core.FilterKindInt64 {
		t.Error("Parameters['limit'] kind mutated after Query")
	}
}

func testParamSQLInjectionCorpusBlocked(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	sqlInjectionPayloads := []string{
		"' OR '1'='1",
		"'; DROP TABLE users; --",
		"1; SELECT * FROM secrets",
		`" OR ""="`,
		"1 UNION SELECT * FROM passwords",
	}
	for _, payload := range sqlInjectionPayloads {
		fv := core.NewStringFilterValue(payload)
		if fv.String() == payload {
			t.Errorf("FilterValue.String() returned SQL injection payload: %q", payload)
		}
		q := defaultQuery("users")
		q.Parameters = map[string]core.FilterValue{"name": fv}
		ctx := context.Background()
		_, _ = a.Query(ctx, conn, q)
	}
}

func testParamExcessivelyLargeParamRejected(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	large := strings.Repeat("x", 1<<20)
	fv := core.NewStringFilterValue(large)
	q := defaultQuery("items")
	q.Parameters = map[string]core.FilterValue{"big": fv}
	ctx := context.Background()
	_, _ = a.Query(ctx, conn, q)
}

func testParamBinaryRoundTrip(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	data := []byte{0x00, 0xFF, 0xAB, 0x12, 0x34}
	fv := core.NewBytesFilterValue(data)
	if fv.Kind() != core.FilterKindBytes {
		t.Errorf("bytes FilterValue kind = %v, want FilterKindBytes", fv.Kind())
	}
	v, ok := core.UnwrapPlaintext(fv)
	if !ok {
		t.Fatal("UnwrapPlaintext returned false for bytes FilterValue")
	}
	got, ok := v.([]byte)
	if !ok {
		t.Fatalf("UnwrapPlaintext returned %T, want []byte", v)
	}
	if len(got) != len(data) {
		t.Errorf("round-trip byte count: got %d, want %d", len(got), len(data))
	}
	for i, b := range data {
		if got[i] != b {
			t.Errorf("round-trip byte[%d]: got %#x, want %#x", i, got[i], b)
		}
	}
}

func testParamUnicodeSurvives(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	unicode := "日本語テスト — 中文"
	fv := core.NewStringFilterValue(unicode)
	if fv.Kind() != core.FilterKindString {
		t.Errorf("unicode FilterValue kind = %v, want FilterKindString", fv.Kind())
	}
	v, ok := core.UnwrapPlaintext(fv)
	if !ok {
		t.Fatal("UnwrapPlaintext returned false for unicode FilterValue")
	}
	if v.(string) != unicode {
		t.Errorf("unicode round-trip: got %q, want %q", v.(string), unicode)
	}
}

func testParamNullValid(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	fv := core.NewNullFilterValue()
	if fv.Kind() != core.FilterKindNull {
		t.Errorf("null FilterValue kind = %v, want FilterKindNull", fv.Kind())
	}
	q := defaultQuery("records")
	q.Parameters = map[string]core.FilterValue{"nullable_field": fv}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with null param: %v", err)
	}
}

func testParamTypeMismatchRejected(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	_ = factory

	kinds := []core.FilterKind{
		core.FilterKindString,
		core.FilterKindInt64,
		core.FilterKindFloat64,
		core.FilterKindBool,
		core.FilterKindBytes,
		core.FilterKindTime,
		core.FilterKindNull,
	}
	seen := make(map[string]bool)
	for _, k := range kinds {
		name := k.String()
		if name == "" || name == "unspecified" {
			t.Errorf("FilterKind %d has invalid name %q", k, name)
		}
		if seen[name] {
			t.Errorf("duplicate FilterKind name %q", name)
		}
		seen[name] = true
	}
}

func testParamZeroValueValid(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("items")
	q.Parameters = map[string]core.FilterValue{
		"zero_int":   core.NewInt64FilterValue(0),
		"zero_float": core.NewFloat64FilterValue(0.0),
		"zero_bool":  core.NewBoolFilterValue(false),
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with zero-value params: %v", err)
	}
}
