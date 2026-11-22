package salesforce

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestQuery_BuildsSOQLEndpointAndMetadata(t *testing.T) {
	var gotURL string
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		gotURL = r.URL.String()
		return jsonResp(200, `{"totalSize":1,"done":true,"records":[{"Id":"1"}]}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	res, err := a.Query(context.Background(), conn, core.Query{Target: "Account"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(gotURL, "/services/data/v59.0/query?q=") {
		t.Fatalf("url=%s", gotURL)
	}
	if !strings.Contains(gotURL, url.QueryEscape("SELECT FIELDS(ALL) FROM Account")) {
		t.Fatalf("soql not in url: %s", gotURL)
	}
	if res.AdapterID != "salesforce" || res.BytesRead == 0 {
		t.Fatalf("result=%+v", res)
	}
	if res.RowCount != 0 {
		t.Fatal("Query must carry metadata only; rows flow through Stream")
	}
}

func TestQuery_InvalidTargetFailsClosed(t *testing.T) {
	a := mustNewWith(t, okDriver200(), staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Query(context.Background(), conn, core.Query{Target: "://malformed"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestQuery_FallsBackToConfiguredSObject(t *testing.T) {
	var gotURL string
	drv := driverFunc(func(_ context.Context, r *http.Request) (*http.Response, error) {
		gotURL = r.URL.String()
		return jsonResp(200, `{"done":true,"records":[]}`), nil
	})
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Query(context.Background(), conn, core.Query{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(gotURL, url.QueryEscape("FROM Account")) {
		t.Fatalf("expected fallback to configured SObject: %s", gotURL)
	}
}

func TestQuery_AuthErrorFailsClosed(t *testing.T) {
	a := mustNewWith(t, okDriver200(), errTS{err: errors.New("expired")})
	conn := mustConnect(t, a)
	if _, err := a.Query(context.Background(), conn, core.Query{Target: "Account"}); errCode(err) != core.PERMISSION_DENIED {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestQuery_HTTPErrorMaps(t *testing.T) {
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) { return jsonResp(500, `{}`), nil })
	a := mustNewWith(t, drv, staticTS("t"))
	conn := mustConnect(t, a)
	if _, err := a.Query(context.Background(), conn, core.Query{Target: "Account"}); errCode(err) != core.SOURCE_UNAVAILABLE {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestQuery_ClosedConn(t *testing.T) {
	a := mustNew(t)
	conn := mustConnect(t, a)
	_ = a.Close(conn)
	if _, err := a.Query(context.Background(), conn, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}
