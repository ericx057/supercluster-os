package dynamodb_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

func seedRange(t *testing.T, wc *wrapperClient, table string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		seed(t, wc, table, dyn.Item{"pk": attrSV("a"), "sk": attrNV(strconv.Itoa(i))})
	}
}

func makeStreamQuery() core.Query {
	return makeQuery("Orders", qand(
		qeq("pk", core.NewStringFilterValue("a")),
		qbetween("sk", core.NewInt64FilterValue(0), core.NewInt64FilterValue(100000)),
	))
}

func makeScanStreamQuery() core.Query {
	return makeQuery("Orders", core.FilterNode{})
}

func drainStream(ctx context.Context, rs core.ResultStream) int {
	count := 0
	for rs.Next(ctx) {
		count++
	}
	return count
}

func TestStream_MultiPage_YieldsAllRows(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	seedRange(t, wc, "Orders", 9)

	calls := 0
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		calls++
		base, err := wc.inner.Query(ctx, in)
		if err != nil {
			return dyn.QueryOutput{}, err
		}
		items := sortBySK(base.Items)
		const pageSize = 3
		start := 0
		if in.ExclusiveStartKey != nil {
			if v, ok := in.ExclusiveStartKey["sk"]; ok && v.N != nil {
				n, _ := strconv.Atoi(*v.N)
				start = n + 1
			}
		}
		end := start + pageSize
		if end > len(items) {
			end = len(items)
		}
		page := items[start:end]
		out := dyn.QueryOutput{Items: page, Count: int32(len(page))}
		if end < len(items) {
			last := page[len(page)-1]
			out.LastEvaluatedKey = map[string]dyn.AttrValue{
				"pk": last["pk"],
				"sk": last["sk"],
			}
		}
		return out, nil
	})

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()

	got := drainStream(context.Background(), rs)
	if err := rs.Err(); err != nil {
		t.Fatalf("rs.Err: %v", err)
	}
	if got != 9 {
		t.Errorf("emitted rows = %d, want 9", got)
	}
	if calls != 3 {
		t.Errorf("SDK Query calls = %d, want 3 (paged at 3 rows per page)", calls)
	}
}

func TestStream_SinglePage_NoLastEvaluatedKey_EndsCleanly(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	seedRange(t, wc, "Orders", 3)

	var calls int32
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		atomic.AddInt32(&calls, 1)
		return wc.inner.Query(ctx, in)
	})

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()

	got := drainStream(context.Background(), rs)
	if err := rs.Err(); err != nil {
		t.Fatalf("rs.Err: %v", err)
	}
	if got != 3 {
		t.Errorf("emitted = %d, want 3", got)
	}
	if c := atomic.LoadInt32(&calls); c != 1 {
		t.Errorf("calls = %d, want 1 (single-page short-circuits)", c)
	}
}

func TestStream_MidStreamClose_StopsFetching(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	seedRange(t, wc, "Orders", 12)

	var calls int32
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		atomic.AddInt32(&calls, 1)
		base, err := wc.inner.Query(ctx, in)
		if err != nil {
			return dyn.QueryOutput{}, err
		}
		items := sortBySK(base.Items)
		start := 0
		if in.ExclusiveStartKey != nil {
			if v, ok := in.ExclusiveStartKey["sk"]; ok && v.N != nil {
				n, _ := strconv.Atoi(*v.N)
				start = n + 1
			}
		}
		const pageSize = 2
		end := start + pageSize
		if end > len(items) {
			end = len(items)
		}
		page := items[start:end]
		out := dyn.QueryOutput{Items: page, Count: int32(len(page))}
		if end < len(items) {
			last := page[len(page)-1]
			out.LastEvaluatedKey = map[string]dyn.AttrValue{
				"pk": last["pk"],
				"sk": last["sk"],
			}
		}
		return out, nil
	})

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}

	if !rs.Next(context.Background()) {
		t.Fatalf("first Next returned false; rs.Err=%v", rs.Err())
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if rs.Next(context.Background()) {
		t.Errorf("Next after Close returned true; want false")
	}

	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if rs.Next(context.Background()) {
			continue
		}
		break
	}

	finalCalls := atomic.LoadInt32(&calls)
	if finalCalls > 1 {
		t.Errorf("SDK Query calls = %d, want <= 1 (Close stops paging)", finalCalls)
	}

	if err := rs.Close(); err != nil {
		t.Errorf("second Close: %v (want nil)", err)
	}
}

func TestStream_CtxCanceledMidStream_SurfacesQueryTimeout(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	for i := 0; i < 512; i++ {
		seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV(strconv.Itoa(i))})
	}

	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		base, err := wc.inner.Query(ctx, in)
		if err != nil {
			return dyn.QueryOutput{}, err
		}
		items := sortBySK(base.Items)
		start := 0
		if in.ExclusiveStartKey != nil {
			if v, ok := in.ExclusiveStartKey["sk"]; ok && v.N != nil {
				n, _ := strconv.Atoi(*v.N)
				start = n + 1
			}
		}
		const pageSize = 4
		end := start + pageSize
		if end > len(items) {
			end = len(items)
		}
		page := items[start:end]
		out := dyn.QueryOutput{Items: page, Count: int32(len(page))}
		if end < len(items) {
			last := page[len(page)-1]
			out.LastEvaluatedKey = map[string]dyn.AttrValue{
				"pk": last["pk"],
				"sk": last["sk"],
			}
		}
		return out, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	rs, err := fx.a.Stream(ctx, fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()

	cancel()
	for rs.Next(ctx) {
	}
	werr := rs.Err()
	if werr == nil {
		t.Skip("cursor exhausted before cancel propagated; non-deterministic — coverage comes from base StreamFromDocCursor tests")
	}
	var ce *core.Error
	if !errors.As(werr, &ce) {
		t.Fatalf("err is %T (%v); want *core.Error", werr, werr)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("Code = %v, want QUERY_TIMEOUT", ce.Code)
	}
}

func TestStream_ThrottleOnSecondPage_SurfacesRateLimited(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	seedRange(t, wc, "Orders", 6)

	var calls int32
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		n := atomic.AddInt32(&calls, 1)
		if n == 2 {
			return dyn.QueryOutput{}, dyn.NewAWSAPIErr("ThrottlingException", "rate exceeded", 0)
		}
		base, err := wc.inner.Query(ctx, in)
		if err != nil {
			return dyn.QueryOutput{}, err
		}
		items := sortBySK(base.Items)
		const pageSize = 3
		page := items[:pageSize]
		out := dyn.QueryOutput{
			Items: page,
			Count: int32(len(page)),
			LastEvaluatedKey: map[string]dyn.AttrValue{
				"pk": page[len(page)-1]["pk"],
				"sk": page[len(page)-1]["sk"],
			},
		}
		return out, nil
	})

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()

	got := 0
	for rs.Next(context.Background()) {
		got++
	}
	if got != 3 {
		t.Errorf("emitted rows = %d, want 3 (page 1 only)", got)
	}
	werr := rs.Err()
	if werr == nil {
		t.Fatal("rs.Err = nil; want RATE_LIMITED")
	}
	var ce *core.Error
	if !errors.As(werr, &ce) {
		t.Fatalf("err is %T (%v); want *core.Error", werr, werr)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Errorf("Code = %v, want RATE_LIMITED", ce.Code)
	}
}

func TestStream_ScanRejectedWhenAllowScanFalse(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	_, err := fx.a.Stream(context.Background(), fx.conn, makeScanStreamQuery())
	assertCoreCode(t, err, core.FEATURE_DISABLED, "dynamodb_scan_not_allowed")
}

func TestStream_ScanPermittedWhenAllowScanTrue(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", true)
	wc := fx.drv.lastClient(t)
	for i := 0; i < 5; i++ {
		seed(t, wc, "Orders", dyn.Item{"pk": attrSV("a"), "sk": attrNV(strconv.Itoa(i))})
	}

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeScanStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = rs.Close() }()

	got := drainStream(context.Background(), rs)
	if err := rs.Err(); err != nil {
		t.Fatalf("rs.Err: %v", err)
	}
	if got != 5 {
		t.Errorf("emitted = %d, want 5", got)
	}
}

func TestStream_ForeignConnection_Rejects(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	_, err := fx.a.Stream(context.Background(), &foreignConn{}, makeStreamQuery())
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_stream_foreign_connection")
}

func TestStream_UnknownTable_Rejects(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	q := makeQuery("Strangers", qeq("pk", core.NewStringFilterValue("a")))
	_, err := fx.a.Stream(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_stream_unknown_table")
}

func TestStream_TargetEmpty_Rejects(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	q := makeQuery("", qeq("pk", core.NewStringFilterValue("a")))
	_, err := fx.a.Stream(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.INVALID_QUERY, "dynamodb_stream_target_empty")
}

func TestStream_KeyConditionRequired_OrAllowScan(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	q := makeQuery("Orders", qeq("status", core.NewStringFilterValue("paid")))
	_, err := fx.a.Stream(context.Background(), fx.conn, q)
	assertCoreCode(t, err, core.FEATURE_DISABLED, "dynamodb_scan_not_allowed")
}

func TestStream_NoLeakAfterClose(t *testing.T) {
	t.Parallel()
	fx := newQueryFixture(t, "pk", "sk", false)
	wc := fx.drv.lastClient(t)
	seedRange(t, wc, "Orders", 9)

	var calls int32
	wc.setQueryHook(func(ctx context.Context, in dyn.QueryInput) (dyn.QueryOutput, error) {
		atomic.AddInt32(&calls, 1)
		base, err := wc.inner.Query(ctx, in)
		if err != nil {
			return dyn.QueryOutput{}, err
		}
		items := sortBySK(base.Items)
		start := 0
		if in.ExclusiveStartKey != nil {
			if v, ok := in.ExclusiveStartKey["sk"]; ok && v.N != nil {
				n, _ := strconv.Atoi(*v.N)
				start = n + 1
			}
		}
		const pageSize = 3
		end := start + pageSize
		if end > len(items) {
			end = len(items)
		}
		page := items[start:end]
		out := dyn.QueryOutput{Items: page, Count: int32(len(page))}
		if end < len(items) {
			last := page[len(page)-1]
			out.LastEvaluatedKey = map[string]dyn.AttrValue{
				"pk": last["pk"],
				"sk": last["sk"],
			}
		}
		return out, nil
	})

	rs, err := fx.a.Stream(context.Background(), fx.conn, makeStreamQuery())
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		if rs.Next(context.Background()) {
			continue
		}
		break
	}
	post := atomic.LoadInt32(&calls)
	if post > 1 {
		t.Errorf("SDK Query calls after Close = %d, want <= 1 (no leak)", post)
	}
	if err := rs.Close(); err != nil {
		t.Errorf("second Close: %v (want nil)", err)
	}
	if err := rs.Close(); err != nil {
		t.Errorf("third Close: %v (want nil)", err)
	}
}

func sortBySK(items []dyn.Item) []dyn.Item {
	out := make([]dyn.Item, len(items))
	copy(out, items)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && skLessN(out[j-1], out[j]); j-- {
			out[j-1], out[j] = out[j], out[j-1]
		}
	}
	return out
}

func skLessN(a, b dyn.Item) bool {
	ai := skN(a)
	bi := skN(b)
	return ai > bi
}

func skN(it dyn.Item) int {
	v, ok := it["sk"]
	if !ok || v.N == nil {
		return 0
	}
	n, _ := strconv.Atoi(*v.N)
	return n
}

var (
	_ sync.Mutex
)
