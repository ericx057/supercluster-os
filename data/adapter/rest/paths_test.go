package rest

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func connect(t *testing.T, fd *fakeDriver) (*RestAdapter, core.Connection) {
	t.Helper()
	a := newRestAdapter(t, fd)
	conn, err := a.Connect(context.Background(), newConnConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	return a, conn
}

func TestQuery_GET_RoundTrip(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/users", fakeResponse{
		Status: 200,
		Body:   []byte(`[{"id":1}]`),
	})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	res, err := a.Query(context.Background(), conn, core.Query{Target: "/users"})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	if res.AdapterID != "rest" {
		t.Fatalf("adapter=%s", res.AdapterID)
	}
	if res.BytesRead == 0 {
		t.Fatalf("bytes=%d", res.BytesRead)
	}
}

func TestQuery_GET_BuildsURL(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/users?limit=10", fakeResponse{Status: 200, Body: []byte("[]")})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, core.Query{Target: "/users", Limit: 10})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
}

func TestQuery_4xx_TranslatesToInvalidQuery(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 400, Body: []byte(`{"error":"bad"}`)})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, core.Query{Target: "/x"})
	if err == nil {
		t.Fatal("expected error")
	}
	var ce *core.Error
	if !asCoreErr(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err=%v", err)
	}
}

func TestQuery_5xx_TranslatesToSourceUnavailable(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 503})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, core.Query{Target: "/x"})
	if err == nil {
		t.Fatal("expected error")
	}
	var ce *core.Error
	if !asCoreErr(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("err=%v", err)
	}
}

func TestQuery_AuthHeaderApplied(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 200, Body: []byte("[]")})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, _ = a.Query(context.Background(), conn, core.Query{Target: "/x"})
	last := fd.LastRequest()
	if last == nil || last.Header.Get("Authorization") != "Bearer tk" {
		t.Fatalf("auth header missing: %+v", last)
	}
}

func TestMutate_POST_Insert(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://api.example.test/v1/users", fakeResponse{Status: 201, Body: []byte(`{"id":1}`)})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	rec := map[string]core.FilterValue{"name": core.NewStringFilterValue("alice")}
	res, err := a.Mutate(context.Background(), conn, core.Mutation{
		Target: "/users",
		Verb:   core.MutationVerbInsert,
		Record: rec,
	})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	if res.RowCount != 1 {
		t.Fatalf("rows=%d", res.RowCount)
	}
}

func TestMutate_PUT_Update(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("PUT", "https://api.example.test/v1/users", fakeResponse{Status: 200})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, core.Mutation{
		Target: "/users",
		Verb:   core.MutationVerbUpdate,
		Record: map[string]core.FilterValue{"name": core.NewStringFilterValue("a")},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestMutate_DELETE(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("DELETE", "https://api.example.test/v1/users", fakeResponse{Status: 204})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Mutate(context.Background(), conn, core.Mutation{Target: "/users", Verb: core.MutationVerbDelete})
	if err != nil {
		t.Fatal(err)
	}
}

func TestMutate_IdempotencyKeyForwarded(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("POST", "https://api.example.test/v1/users", fakeResponse{Status: 201})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, _ = a.Mutate(context.Background(), conn, core.Mutation{
		Target:         "/users",
		Verb:           core.MutationVerbInsert,
		IdempotencyKey: "ikey-1",
	})
	last := fd.LastRequest()
	if last.Header.Get("Idempotency-Key") != "ikey-1" {
		t.Fatalf("missing idempotency key: %v", last.Header)
	}
}

func TestStream_YieldsOneRowPerLine(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 200, Body: []byte("line1\nline2\n")})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, core.Query{Target: "/x"})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	defer s.Close()
	count := 0
	for s.Next(context.Background()) {
		count++
	}
	if count != 2 {
		t.Fatalf("rows=%d", count)
	}
	if err := s.Err(); err != nil {
		t.Fatalf("stream err=%v", err)
	}
}

func TestStream_RowReader_NDJSON(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 200, Body: []byte(`{"id":1,"name":"a"}` + "\n" + `{"id":2,"extra":true}` + "\n")})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	s, err := a.Stream(context.Background(), conn, core.Query{Target: "/x"})
	if err != nil {
		t.Fatalf("err=%v", err)
	}
	defer s.Close()
	r, ok := s.(core.RowReader)
	if !ok {
		t.Fatalf("%T does not implement core.RowReader", s)
	}
	var rows [][]any
	for s.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	if !reflect.DeepEqual(r.Columns(), []string{"id", "name"}) {
		t.Fatalf("columns=%v", r.Columns())
	}
	if want := [][]any{{int64(1), "a"}, {int64(2), nil}}; !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows=%#v want %#v", rows, want)
	}
}

func TestStream_RowReader_JSONArray(t *testing.T) {
	for name, tc := range map[string]struct {
		body    string
		wantErr bool
	}{
		"one line":    {body: ` [{"id":1,"name":"a"},{"id":2}]`},
		"pretty":      {body: "\n[\n  {\"id\": 1, \"name\": \"a\"},\n  {\"id\": 2}\n]\n"},
		"truncated":   {body: `[{"id":1,"name":"a"},{"id":2}`, wantErr: true},
		"bad element": {body: `[{"id":1,"name":"a"},{"id":2},}]`, wantErr: true},
		"empty":       {body: `[]`},
		"trailing":    {body: "[{\"id\":1,\"name\":\"a\"},{\"id\":2}]\n[{\"id\":3}]\n", wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			fd := newFakeDriver()
			fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 200, Body: []byte(tc.body)})
			a, conn := connect(t, fd)
			defer a.Close(conn)
			s, err := a.Stream(context.Background(), conn, core.Query{Target: "/x"})
			if err != nil {
				t.Fatalf("err=%v", err)
			}
			defer s.Close()
			r := s.(core.RowReader)
			var rows [][]any
			for s.Next(context.Background()) {
				rows = append(rows, append([]any(nil), r.Row()...))
			}
			if tc.wantErr {
				if s.Err() == nil {
					t.Fatalf("want a stream error, rows=%v", rows)
				}
				return
			}
			if err := s.Err(); err != nil {
				t.Fatalf("stream err=%v", err)
			}
			want := [][]any{{int64(1), "a"}, {int64(2), nil}}
			if tc.body == `[]` {
				want = nil
			}
			if !reflect.DeepEqual(rows, want) {
				t.Fatalf("rows=%#v want %#v", rows, want)
			}
		})
	}
}

func TestStream_4xx_Translates(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 401})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Stream(context.Background(), conn, core.Query{Target: "/x"})
	if err == nil {
		t.Fatal("expected error")
	}
	var ce *core.Error
	if !asCoreErr(err, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("err=%v", err)
	}
}

func asCoreErr(err error, dst **core.Error) bool {
	if ce, ok := err.(*core.Error); ok {
		*dst = ce
		return true
	}
	return false
}

func TestQuery_4xx_NoBodyInError(t *testing.T) {
	const secret = "deeply-internal-row-value"
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/x", fakeResponse{Status: 400, Body: []byte(secret)})
	a, conn := connect(t, fd)
	defer a.Close(conn)
	_, err := a.Query(context.Background(), conn, core.Query{Target: "/x"})
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("body leaked into error surface: %v", err)
	}
}
