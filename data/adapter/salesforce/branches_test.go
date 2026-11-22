package salesforce

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type otherConn struct{}

func (otherConn) ID() string   { return "other" }
func (otherConn) Close() error { return nil }

func TestMutate_CtxCancelledTimesOut(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := mustNew(t).Mutate(ctx, nil, core.Mutation{}); errCode(err) != core.QUERY_TIMEOUT {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestClose_Nil(t *testing.T) {
	if err := mustNew(t).Close(nil); err != nil {
		t.Fatal(err)
	}
}

func TestGateRejectsDisallowedHost(t *testing.T) {
	a := mustNewWith(t, okDriver200(), staticTS("t"))
	cfg := validConnConfig()
	cfg.Options["allowed_hosts"] = "not-the-instance.example.com"
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := a.Query(ctx, conn, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("query: %v", errCode(err))
	}
	if _, err := a.Stream(ctx, conn, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("stream: %v", errCode(err))
	}
	if _, err := a.Introspect(ctx, conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("introspect: %v", errCode(err))
	}
	if err := a.Ping(ctx, conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("ping: %v", errCode(err))
	}
}

func TestStream_AuthErrorFailsClosed(t *testing.T) {
	a := mustNewWith(t, okDriver200(), errTS{err: errors.New("expired")})
	conn := mustConnect(t, a)
	if _, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"}); errCode(err) != core.PERMISSION_DENIED {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestIntrospect_AuthErrorFailsClosed(t *testing.T) {
	a := mustNewWith(t, describeDriver(), errTS{err: errors.New("expired")})
	conn := mustConnect(t, a)
	if _, err := a.Introspect(context.Background(), conn); errCode(err) != core.PERMISSION_DENIED {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestWrongConnType(t *testing.T) {
	a := mustNew(t)
	ctx := context.Background()
	if _, err := a.Query(ctx, otherConn{}, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("query: %v", errCode(err))
	}
	if _, err := a.Stream(ctx, otherConn{}, core.Query{Target: "Account"}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("stream: %v", errCode(err))
	}
	if _, err := a.Introspect(ctx, otherConn{}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("introspect: %v", errCode(err))
	}
	if err := a.Ping(ctx, otherConn{}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("ping: %v", errCode(err))
	}
}
