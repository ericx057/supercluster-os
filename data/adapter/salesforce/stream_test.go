package salesforce

import (
	"context"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func pagedDriver() HttpDriver {
	return driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, "/query/01g") {
			return jsonResp(200, `{"done":true,"records":[{"Id":"3"}]}`), nil
		}
		return jsonResp(200, `{"done":false,"nextRecordsUrl":"/services/data/v59.0/query/01g","records":[{"Id":"1"},{"Id":"2"}]}`), nil
	})
}

func rowsOf(t *testing.T, st core.ResultStream) []string {
	t.Helper()
	rower, ok := st.(core.RowReader)
	if !ok {
		t.Fatal("stream does not implement core.RowReader")
	}
	var ids []string
	for st.Next(context.Background()) {
		ids = append(ids, rower.Row()[slices.Index(rower.Columns(), "Id")].(string))
	}
	return ids
}

func TestStream_RowReader_DropsAttributes(t *testing.T) {
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		return jsonResp(200, `{"done":true,"records":[{"attributes":{"type":"Account"},"Id":"1","Amount":12.5},{"attributes":{"type":"Account"},"Id":"2","Amount":null,"X":1}]}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	st, err := a.Stream(context.Background(), mustConnect(t, a), core.Query{Target: "Account"})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	r := st.(core.RowReader)
	var rows [][]any
	for st.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	if !reflect.DeepEqual(r.Columns(), []string{"Amount", "Id"}) {
		t.Fatalf("columns=%v", r.Columns())
	}
	if want := [][]any{{12.5, "1"}, {nil, "2"}}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows=%#v want %#v", rows, want)
	}
}

func TestStream_PaginatesAllRecords(t *testing.T) {
	a := mustNewWith(t, pagedDriver(), staticTS("t"))
	conn := mustConnect(t, a)
	st, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ids := rowsOf(t, st)
	if st.Err() != nil {
		t.Fatal(st.Err())
	}
	if strings.Join(ids, ",") != "1,2,3" {
		t.Fatalf("ids=%v", ids)
	}
}

func TestStream_CancelStops(t *testing.T) {
	a := mustNewWith(t, pagedDriver(), staticTS("t"))
	conn := mustConnect(t, a)
	st, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if st.Next(ctx) {
		t.Fatal("Next must return false on a cancelled ctx")
	}
	if st.Err() == nil {
		t.Fatal("Err should reflect cancellation")
	}
}

func TestStream_AfterClose(t *testing.T) {
	a := mustNewWith(t, okDriver200(), staticTS("t"))
	conn := mustConnect(t, a)
	st, _ := a.Stream(context.Background(), conn, core.Query{Target: "Account"})
	_ = st.Close()
	if st.Next(context.Background()) {
		t.Fatal("Next after Close must be false")
	}
}

func TestStream_FirstPageErrorFailsClosed(t *testing.T) {
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) { return jsonResp(500, `{}`), nil })
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"}); err == nil {
		t.Fatal("want error on first-page failure")
	}
}

func TestStream_NextPageErrorSetsErr(t *testing.T) {
	calls := 0
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return jsonResp(200, `{"done":false,"nextRecordsUrl":"/services/data/v59.0/query/01g","records":[{"Id":"1"}]}`), nil
		}
		return jsonResp(500, `{}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	st, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ids := rowsOf(t, st)
	if len(ids) != 1 || ids[0] != "1" {
		t.Fatalf("expected 1 record before page-2 error, got %v", ids)
	}
	if st.Err() == nil {
		t.Fatal("want Err set after page-2 failure")
	}
}

func TestStream_StreamedBody(t *testing.T) {
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) {
		return streamedResp(200, `{"done":true,"records":[{"Id":"1"}]}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	st, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if ids := rowsOf(t, st); len(ids) != 1 || ids[0] != "1" {
		t.Fatalf("ids=%v", ids)
	}
}

func TestStream_InvalidTargetFailsClosed(t *testing.T) {
	a := mustNewWith(t, okDriver200(), staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Stream(context.Background(), conn, core.Query{Target: "://malformed"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestStream_DecodeErrorFailsClosed(t *testing.T) {
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) {
		return jsonResp(200, `{bad json`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestStream_CtxCancelledFailsClosed(t *testing.T) {
	a := mustNewWith(t, okDriver200(), staticTS("t"))
	conn := mustConnect(t, a)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.Stream(ctx, conn, core.Query{Target: "Account"}); errCode(err) != core.QUERY_TIMEOUT {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestStream_ClosedConn(t *testing.T) {
	a := mustNew(t)
	conn := mustConnect(t, a)
	_ = a.Close(conn)
	if _, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}
