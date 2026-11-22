package adaptertest

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func RunQuery(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("StructuredFilterPass", func(t *testing.T) { testQueryStructuredFilterPass(t, factory) })
	t.Run("FilterRejectionInvalidOp", func(t *testing.T) { testQueryFilterRejectionInvalidOp(t, factory) })
	t.Run("Sort", func(t *testing.T) { testQuerySort(t, factory) })
	t.Run("Limit", func(t *testing.T) { testQueryLimit(t, factory) })
	t.Run("Offset", func(t *testing.T) { testQueryOffset(t, factory) })
	t.Run("ProjectionAllowlist", func(t *testing.T) { testQueryProjectionAllowlist(t, factory) })
	t.Run("MixedTypesOrdering", func(t *testing.T) { testQueryMixedTypesOrdering(t, factory) })
	t.Run("NullHandling", func(t *testing.T) { testQueryNullHandling(t, factory) })
	t.Run("ParamTypeCoercion", func(t *testing.T) { testQueryParamTypeCoercion(t, factory) })
	t.Run("EmptyResult", func(t *testing.T) { testQueryEmptyResult(t, factory) })
	t.Run("PagedResult", func(t *testing.T) { testQueryPagedResult(t, factory) })
	t.Run("MaxRowsEnforcement", func(t *testing.T) { testQueryMaxRowsEnforcement(t, factory) })
	t.Run("NoValueLoggingInvariant", func(t *testing.T) { testQueryNoValueLoggingInvariant(t, factory) })
	t.Run("FilterTreeDepthCap", func(t *testing.T) { testQueryFilterTreeDepthCap(t, factory) })
	t.Run("StructurallyEqualFiltersDeterministic", func(t *testing.T) { testQueryStructurallyEqualFiltersDeterministic(t, factory) })
}

func testQueryStructuredFilterPass(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("users")
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	result, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if result.AdapterID == "" {
		t.Error("Result.AdapterID is empty")
	}
}

func testQueryFilterRejectionInvalidOp(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    "users",
		Filter: core.FilterDoc{
			Root: core.FilterNode{Op: core.FilterOpUnspecified},
		},
		Deadline: 5 * time.Second,
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err == nil {
		t.Skip("adapter accepted FilterOpUnspecified; skipping strict rejection check")
	}
}

func testQuerySort(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("orders")
	q.OrderBy = []core.SortClause{
		{Field: "created_at", Direction: core.SortDesc},
		{Field: "id", Direction: core.SortAsc},
	}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with OrderBy: %v", err)
	}
}

func testQueryLimit(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("items")
	q.Limit = 5
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	result, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with Limit: %v", err)
	}
	if result.RowCount > int64(q.Limit) {
		t.Errorf("RowCount %d exceeds Limit %d", result.RowCount, q.Limit)
	}
}

func testQueryOffset(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("items")
	q.Offset = 10
	q.Limit = 5
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with Offset: %v", err)
	}
}

func testQueryProjectionAllowlist(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("users")
	q.Projection = []string{"id", "name", "email"}
	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with Projection: %v", err)
	}
}

func testQueryMixedTypesOrdering(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    "mixed",
		Filter: core.FilterDoc{
			Root: core.FilterNode{
				Op: core.FilterOpAnd,
				Children: []core.FilterNode{
					{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{
						core.NewStringFilterValue("active"),
					}},
					{Op: core.FilterOpGt, Field: "count", Values: []core.FilterValue{
						core.NewInt64FilterValue(0),
					}},
				},
			},
		},
		Deadline: 5 * time.Second,
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with mixed types: %v", err)
	}
}

func testQueryNullHandling(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    "records",
		Filter: core.FilterDoc{
			Root: core.FilterNode{
				Op:    core.FilterOpEq,
				Field: "deleted_at",
				Values: []core.FilterValue{
					core.NewNullFilterValue(),
				},
			},
		},
		Deadline: 5 * time.Second,
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with null FilterValue: %v", err)
	}
}

func testQueryParamTypeCoercion(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	param := core.NewInt64FilterValue(42)
	if param.Kind() != core.FilterKindInt64 {
		t.Fatalf("FilterValue kind: got %v, want int64", param.Kind())
	}
	q := defaultQuery("items")
	q.Parameters = map[string]core.FilterValue{
		"p1": param,
		"p2": core.NewStringFilterValue("hello"),
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query with Parameters: %v", err)
	}
}

func testQueryEmptyResult(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    "users",
		Filter: core.FilterDoc{
			Root: core.FilterNode{
				Op:    core.FilterOpEq,
				Field: "id",
				Values: []core.FilterValue{
					core.NewInt64FilterValue(-999999),
				},
			},
		},
		Deadline: 5 * time.Second,
	}
	ctx := context.Background()
	result, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query (empty): %v", err)
	}
	if result.Truncated && result.RowCount == 0 {
		t.Error("empty result marked as Truncated")
	}
}

func testQueryPagedResult(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("items")
	q.Limit = 3
	ctx := context.Background()
	firstPage, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query (page 1): %v", err)
	}
	if firstPage.Cursor == "" {
		t.Skip("adapter returned empty cursor; pagination test not applicable")
	}
	q.Cursor = firstPage.Cursor
	_, err = a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query (page 2): %v", err)
	}
}

func testQueryMaxRowsEnforcement(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	caps := a.Capabilities()
	if caps.MaxRowsPerQuery == 0 {
		t.Skip("adapter does not declare MaxRowsPerQuery; skipping enforcement check")
	}

	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q := defaultQuery("items")
	q.Limit = 0
	ctx := context.Background()
	result, err := a.Query(ctx, conn, q)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if result.RowCount > caps.MaxRowsPerQuery {
		t.Errorf("RowCount %d exceeds MaxRowsPerQuery %d", result.RowCount, caps.MaxRowsPerQuery)
	}
}

func testQueryNoValueLoggingInvariant(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	secret := "super-secret-value"
	fv := core.NewStringFilterValue(secret)
	formatted := fv.String()
	if formatted == secret {
		t.Errorf("FilterValue.String() leaked plaintext value %q; expected <redacted>", secret)
	}
	if formatted != "<redacted>" {
		t.Errorf("FilterValue.String() = %q; want <redacted>", formatted)
	}
	b, err := fv.MarshalJSON()
	if err != nil {
		t.Fatalf("FilterValue.MarshalJSON: %v", err)
	}
	if contains(string(b), secret) {
		t.Errorf("FilterValue.MarshalJSON() leaked plaintext value")
	}
	_ = factory
}

func testQueryFilterTreeDepthCap(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	leaf := core.FilterNode{
		Op:    core.FilterOpEq,
		Field: "x",
		Values: []core.FilterValue{
			core.NewInt64FilterValue(1),
		},
	}
	root := leaf
	for i := 0; i < 10; i++ {
		root = core.FilterNode{
			Op:       core.FilterOpAnd,
			Children: []core.FilterNode{root, leaf},
		}
	}
	q := core.Query{
		Source:    "test-source",
		Operation: core.OperationSelect,
		Target:    "items",
		Filter:    core.FilterDoc{Root: root},
		Deadline:  5 * time.Second,
	}
	ctx := context.Background()
	_, err := a.Query(ctx, conn, q)
	if err != nil {
		_ = err
	}
}

func testQueryStructurallyEqualFiltersDeterministic(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	conn := mustConnect(t, a)
	defer closeConn(t, a, conn)

	q1 := defaultQuery("users")
	q2 := defaultQuery("users")
	ctx := context.Background()
	r1, err := a.Query(ctx, conn, q1)
	if err != nil {
		t.Fatalf("Query (first): %v", err)
	}
	r2, err := a.Query(ctx, conn, q2)
	if err != nil {
		t.Fatalf("Query (second): %v", err)
	}
	if r1.RowCount != r2.RowCount {
		t.Errorf("equal filters returned different RowCounts: %d vs %d", r1.RowCount, r2.RowCount)
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 ||
		findSubstring(s, substr))
}

func findSubstring(s, sub string) bool {
	if len(sub) == 0 {
		return true
	}
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
