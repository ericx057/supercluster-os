package salesforce

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const acctDescribe = `{"name":"Account","fields":[{"name":"Id","type":"id","nillable":false},{"name":"Name","type":"string","nillable":true}]}`

func describeDriver() HttpDriver {
	return driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/sobjects/Account/describe") {
			return jsonResp(200, acctDescribe), nil
		}
		return jsonResp(404, `{}`), nil
	})
}

func TestIntrospect_MapsSObjectFields(t *testing.T) {
	a := mustNewWith(t, describeDriver(), staticTS("t"))
	conn := mustConnect(t, a)
	sc, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(sc.Objects) != 1 || sc.Objects[0].Name != "Account" {
		t.Fatalf("objects=%+v", sc.Objects)
	}
	cols := sc.Objects[0].Columns
	if len(cols) != 2 {
		t.Fatalf("cols=%+v", cols)
	}
	if cols[0].Name != "Id" || cols[0].Nullable {
		t.Fatalf("col0=%+v", cols[0])
	}
	if cols[1].Name != "Name" || !cols[1].Nullable {
		t.Fatalf("col1=%+v", cols[1])
	}
	if sc.AdapterID != "salesforce" {
		t.Fatalf("adapterID=%v", sc.AdapterID)
	}
}

func TestIntrospect_NoSObjectConfigured(t *testing.T) {
	a := mustNew(t)
	cfg := validConnConfig()
	delete(cfg.Options, "sobject")
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Introspect(context.Background(), conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestIntrospect_NotFoundFailsClosed(t *testing.T) {
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) { return jsonResp(404, `{}`), nil })
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Introspect(context.Background(), conn); err == nil {
		t.Fatal("want error on 404 describe")
	}
}

func TestIntrospect_MalformedJSONFailsClosed(t *testing.T) {
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/describe") {
			return jsonResp(200, `{bad json`), nil
		}
		return jsonResp(404, `{}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Introspect(context.Background(), conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY on malformed describe, got %v", errCode(err))
	}
}

func TestIntrospect_TransportErrorFailsClosed(t *testing.T) {
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) {
		return nil, errors.New("dial tcp: connection refused")
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Introspect(context.Background(), conn); err == nil {
		t.Fatal("want error on transport failure")
	}
}

func TestIntrospect_MissingNameFailsClosed(t *testing.T) {
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/describe") {
			return jsonResp(200, `{"fields":[]}`), nil
		}
		return jsonResp(404, `{}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Introspect(context.Background(), conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY on describe missing name, got %v", errCode(err))
	}
}

func TestIntrospect_EmptyBodyFailsClosed(t *testing.T) {
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/describe") {
			return jsonResp(200, ``), nil
		}
		return jsonResp(404, `{}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Introspect(context.Background(), conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("want INVALID_QUERY on empty describe body, got %v", errCode(err))
	}
}

func TestIntrospect_StreamedBody(t *testing.T) {
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/describe") {
			return streamedResp(200, acctDescribe), nil
		}
		return jsonResp(404, `{}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	sc, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(sc.Objects) != 1 || sc.Objects[0].Name != "Account" {
		t.Fatalf("objects=%+v", sc.Objects)
	}
}

func TestIntrospect_CtxCancelledFailsClosed(t *testing.T) {
	a := mustNewWith(t, describeDriver(), staticTS("t"))
	conn := mustConnect(t, a)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.Introspect(ctx, conn); errCode(err) != core.QUERY_TIMEOUT {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestIntrospect_ClosedConn(t *testing.T) {
	a := mustNew(t)
	conn := mustConnect(t, a)
	_ = a.Close(conn)
	if _, err := a.Introspect(context.Background(), conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}
