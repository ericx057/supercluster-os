package dispatcher

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/conformance"
)

func TestStubIdentityVerifierAcceptsNonEmpty(t *testing.T) {
	t.Parallel()
	v := NewStubIdentityVerifier()
	if err := v.Verify(context.Background(), "t1", "p1"); err != nil {
		t.Fatalf("Verify rejected non-empty pair: %v", err)
	}
}

func TestStubIdentityVerifierRejectsEmptyTenant(t *testing.T) {
	t.Parallel()
	v := NewStubIdentityVerifier()
	err := v.Verify(context.Background(), "", "p1")
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err = %T want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("code = %v want PERMISSION_DENIED", ce.Code)
	}
}

func TestStubIdentityVerifierRejectsEmptyPrincipal(t *testing.T) {
	t.Parallel()
	v := NewStubIdentityVerifier()
	err := v.Verify(context.Background(), "t1", "")
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err = %T want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("code = %v want PERMISSION_DENIED", ce.Code)
	}
}

func TestNoopLoadShedderAlwaysAllows(t *testing.T) {
	t.Parallel()
	ls := NewNoopLoadShedder()
	for _, op := range []string{"query", "mutate", "anything"} {
		if err := ls.Allow(context.Background(), op); err != nil {
			t.Fatalf("Noop shedder rejected %q: %v", op, err)
		}
	}
}

func TestRejectingLoadShedder(t *testing.T) {
	t.Parallel()
	var ls RejectingLoadShedder
	err := ls.Allow(context.Background(), "query")
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err = %T want *core.Error", err)
	}
	if ce.Code != core.RATE_LIMITED {
		t.Fatalf("code = %v want RATE_LIMITED", ce.Code)
	}
}

func TestInMemorySourceResolver_SetResolveDelete(t *testing.T) {
	t.Parallel()
	r := NewInMemorySourceResolver()
	a := conformance.NewNoopAdapter()
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "t1", SourceID: "s1"})
	if err != nil {
		t.Fatalf("noop connect: %v", err)
	}
	src := ResolvedSource{Adapter: a, Connection: conn}
	r.Set("t1", "s1", src)
	got, err := r.Resolve(context.Background(), "t1", "s1")
	if err != nil {
		t.Fatalf("Resolve after Set: %v", err)
	}
	if got.Adapter == nil || got.Connection == nil {
		t.Fatalf("Resolve returned empty ResolvedSource")
	}
	r.Delete("t1", "s1")
	_, err = r.Resolve(context.Background(), "t1", "s1")
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("post-delete err = %T want *core.Error", err)
	}
	if ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("post-delete code = %v want SCHEMA_NOT_FOUND", ce.Code)
	}
}

func TestInMemorySourceResolverTenantIsolation(t *testing.T) {
	t.Parallel()
	r := NewInMemorySourceResolver()
	a := conformance.NewNoopAdapter()
	connA, err := a.Connect(context.Background(), core.ConnectionConfig{Tenant: "tA", SourceID: "shared"})
	if err != nil {
		t.Fatalf("connect A: %v", err)
	}
	r.Set("tA", "shared", ResolvedSource{Adapter: a, Connection: connA})
	_, err = r.Resolve(context.Background(), "tB", "shared")
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("cross-tenant err = %T want *core.Error", err)
	}
	if ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("cross-tenant code = %v want SCHEMA_NOT_FOUND", ce.Code)
	}
}

func TestInMemorySourceResolverConcurrent(t *testing.T) {
	t.Parallel()
	r := NewInMemorySourceResolver()
	a := conformance.NewNoopAdapter()
	ctx := context.Background()
	const N = 64
	var wg sync.WaitGroup
	wg.Add(N * 3)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			conn, err := a.Connect(ctx, core.ConnectionConfig{Tenant: "t", SourceID: "s"})
			if err != nil {
				return
			}
			r.Set("t", id(i), ResolvedSource{Adapter: a, Connection: conn})
		}()
		go func() {
			defer wg.Done()
			_, _ = r.Resolve(ctx, "t", id(i))
		}()
		go func() {
			defer wg.Done()
			r.Delete("t", id(i))
		}()
	}
	wg.Wait()
}

func id(i int) string {
	const base = "src-"
	const digits = "0123456789"
	if i == 0 {
		return base + "0"
	}
	var buf [16]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = digits[i%10]
		i /= 10
	}
	return base + string(buf[pos:])
}
