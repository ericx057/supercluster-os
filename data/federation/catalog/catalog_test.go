package catalog

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/registry"
)

func TestLastSync(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	syncT := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK, LastSync: syncT})
	c := NewUnifiedCatalog(reg, &stubSchemaSource{}, NewInMemoryEntityLinks())

	got, err := c.LastSync(context.Background(), "acme", "zendesk")
	if err != nil || !got.Equal(syncT) {
		t.Fatalf("LastSync = %v, %v; want %v", got, err, syncT)
	}
	if _, err := c.LastSync(context.Background(), "acme", "nope"); err == nil {
		t.Fatal("unknown source must error")
	}
}

type stubSchemaSource struct {
	mu      sync.Mutex
	schemas map[string]core.Schema
	calls   map[string]int
}

func (s *stubSchemaSource) Schema(_ context.Context, _, source string) (core.Schema, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[source]++
	sc, ok := s.schemas[source]
	if !ok {
		return core.Schema{}, core.New(core.SCHEMA_NOT_FOUND, "stub: unknown source")
	}
	return sc, nil
}

func TestUnifiedCatalog_ProjectsSourcesAndFreshness(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK, RateCeilingPerMin: 700})
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "salesforce", AuthState: registry.AuthStateExpired})
	src := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk":    {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}}}}},
			"salesforce": {SourceID: "salesforce"},
		},
		calls: map[string]int{},
	}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())
	u, err := c.Unified(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(u.Sources) != 2 {
		t.Fatalf("want 2 sources, got %d", len(u.Sources))
	}
	byName := map[string]SourceSchema{}
	for _, s := range u.Sources {
		byName[s.Source] = s
	}
	if !byName["zendesk"].Fresh {
		t.Fatal("ok+non-empty source must be Fresh")
	}
	if byName["salesforce"].Fresh {
		t.Fatal("expired source must NOT be Fresh")
	}
	if _, err := c.Object(context.Background(), "acme", "zendesk", "nope"); err == nil {
		t.Fatal("unknown object MUST fail closed")
	}
}

func TestUnifiedCatalog_CacheServesSecondCall(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	src := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
		},
		calls: map[string]int{},
	}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())

	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if src.calls["zendesk"] != 1 {
		t.Fatalf("want 1 schema call (cached), got %d", src.calls["zendesk"])
	}
}

func TestUnifiedCatalog_ExplicitInvalidateRefetchesAdvancedSchema(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	src := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk": {SourceID: "zendesk", SchemaVersion: 1, Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
		},
		calls: map[string]int{},
	}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())

	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	src.schemas["zendesk"] = core.Schema{SourceID: "zendesk", SchemaVersion: 2, Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}, {Name: "comments", Kind: "table"}}}
	c.Invalidate("acme")
	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if src.calls["zendesk"] != 2 {
		t.Fatalf("want 2 schema calls after version-advance + invalidate, got %d", src.calls["zendesk"])
	}
	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if src.calls["zendesk"] != 2 {
		t.Fatalf("want still 2 schema calls (cache), got %d", src.calls["zendesk"])
	}
}

func TestUnifiedCatalog_ExplicitInvalidate(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	src := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
		},
		calls: map[string]int{},
	}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())

	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	c.Invalidate("acme")
	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if src.calls["zendesk"] != 2 {
		t.Fatalf("want 2 schema calls after explicit invalidate, got %d", src.calls["zendesk"])
	}
}

func TestUnifiedCatalog_FailsClosedOnNilCollaboratorsAndEmptyTenant(t *testing.T) {
	c := NewUnifiedCatalog(nil, nil, nil)
	if _, err := c.Unified(context.Background(), "acme"); err == nil {
		t.Fatal("nil collaborators MUST fail closed, not panic")
	}
	if _, err := c.Object(context.Background(), "acme", "zendesk", "tickets"); err == nil {
		t.Fatal("nil collaborators MUST fail closed on Object")
	}
	if _, err := c.Link("acme", "customer"); err == nil {
		t.Fatal("nil link store MUST fail closed")
	}

	reg := registry.NewInMemoryConnectorCatalog()
	src := &stubSchemaSource{schemas: map[string]core.Schema{}, calls: map[string]int{}}
	ok := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())
	if _, err := ok.Unified(context.Background(), ""); err == nil {
		t.Fatal("empty tenant MUST fail closed")
	}
}

func TestUnifiedCatalog_FailingSourceIsIsolated(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "ghost", AuthState: registry.AuthStateOK})
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	src := &stubSchemaSource{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
	}, calls: map[string]int{}}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())
	u, err := c.Unified(context.Background(), "acme")
	if err != nil {
		t.Fatalf("one failing source must not fail the build: %v", err)
	}
	byName := map[string]SourceSchema{}
	for _, s := range u.Sources {
		byName[s.Source] = s
	}
	if z := byName["zendesk"]; !z.Fresh || len(z.Objects) != 1 {
		t.Fatalf("healthy source = %+v, want Fresh with 1 object", z)
	}
	g, ok := byName["ghost"]
	if !ok || g.Fresh || len(g.Objects) != 0 || g.AuthState != AuthStateUnavailable {
		t.Fatalf("failed source = %+v (listed %v), want listed, not Fresh, no objects, unavailable", g, ok)
	}
	if _, err := c.Object(context.Background(), "acme", "zendesk", "tickets"); err != nil {
		t.Fatalf("healthy source's object must resolve: %v", err)
	}
	_, err = c.Object(context.Background(), "acme", "ghost", "tickets")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("failed source's object = %v, want SOURCE_UNAVAILABLE", err)
	}
}

type stallSchemaSource struct{}

func (stallSchemaSource) Schema(ctx context.Context, _, source string) (core.Schema, error) {
	if source == "stalled" {
		<-ctx.Done()
		return core.Schema{}, ctx.Err()
	}
	return core.Schema{SourceID: source, Objects: []core.SchemaObject{{Name: "t", Kind: "table"}}}, nil
}

func TestUnifiedCatalog_StalledSourceIsBounded(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "stalled", AuthState: registry.AuthStateOK})
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "good", AuthState: registry.AuthStateOK})
	c := NewUnifiedCatalog(reg, stallSchemaSource{}, NewInMemoryEntityLinks())
	c.schemaTimeout = 20 * time.Millisecond

	done := make(chan error, 1)
	go func() {
		_, err := c.Object(context.Background(), "acme", "good", "t")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("healthy source behind a stalled one: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled source held the build past its timeout")
	}
}

func TestUnifiedCatalog_CancelledCallerAbortsAndCachesNothing(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "stalled", AuthState: registry.AuthStateOK})
	c := NewUnifiedCatalog(reg, stallSchemaSource{}, NewInMemoryEntityLinks())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Unified(ctx, "acme"); err == nil {
		t.Fatal("a cancelled caller must get an error, not a degraded catalog")
	}
	if len(c.cache) != 0 {
		t.Fatal("an aborted build must not be cached")
	}
}

func TestUnifiedCatalog_ObjectFailsClosedOnArgsAndUnknownSource(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	src := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
		},
		calls: map[string]int{},
	}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())

	for _, args := range [][3]string{
		{"", "zendesk", "tickets"},
		{"acme", "", "tickets"},
		{"acme", "zendesk", ""},
	} {
		if _, err := c.Object(context.Background(), args[0], args[1], args[2]); err == nil {
			t.Fatalf("empty arg MUST fail closed: %v", args)
		}
	}
	var ce *core.Error
	_, err := c.Object(context.Background(), "acme", "unknown-source", "tickets")
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("unknown source: want SCHEMA_NOT_FOUND, got %v", err)
	}
}

func TestUnifiedCatalog_LinkResolvesDeclaredFailsClosedOnUnknown(t *testing.T) {
	links := NewInMemoryEntityLinks()
	if err := links.Put("acme", EntityLink{Name: "customer", LeftSource: "zendesk", LeftField: "cust_id", RightSource: "gcalendar", RightField: "cust_id"}); err != nil {
		t.Fatal(err)
	}
	reg := registry.NewInMemoryConnectorCatalog()
	src := &stubSchemaSource{schemas: map[string]core.Schema{}, calls: map[string]int{}}
	c := NewUnifiedCatalog(reg, src, links)

	got, err := c.Link("acme", "customer")
	if err != nil {
		t.Fatal(err)
	}
	if got.LeftField != "cust_id" || got.RightSource != "gcalendar" {
		t.Fatalf("link mis-resolved: %+v", got)
	}
	var ce *core.Error
	_, err = c.Link("acme", "nope")
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("unknown link: want SCHEMA_NOT_FOUND, got %v", err)
	}
	if _, err := c.Link("other-tenant", "customer"); err == nil {
		t.Fatal("cross-tenant link access MUST fail closed")
	}
}

type hookSchemaSource struct {
	inner SchemaSource
	hook  func()
}

func (h *hookSchemaSource) Schema(ctx context.Context, tenant, source string) (core.Schema, error) {
	if h.hook != nil {
		hook := h.hook
		h.hook = nil
		hook()
	}
	return h.inner.Schema(ctx, tenant, source)
}

func TestUnifiedCatalog_ConcurrentBuildPrefersExistingEntry(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	inner := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
		},
		calls: map[string]int{},
	}
	src := &hookSchemaSource{inner: inner}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())
	src.hook = func() {
		if _, err := c.Unified(context.Background(), "acme"); err != nil {
			t.Errorf("nested build failed: %v", err)
		}
	}
	u, err := c.Unified(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	if len(u.Sources) != 1 {
		t.Fatalf("want 1 source, got %+v", u)
	}
	if inner.calls["zendesk"] != 2 {
		t.Fatalf("want 2 schema calls (outer+nested build), got %d", inner.calls["zendesk"])
	}
	if _, err := c.Unified(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	if inner.calls["zendesk"] != 2 {
		t.Fatalf("want still 2 calls (cached), got %d", inner.calls["zendesk"])
	}
}

func TestUnifiedCatalog_ObjectHit(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK})
	src := &stubSchemaSource{
		schemas: map[string]core.Schema{
			"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{{Name: "tickets", Kind: "table"}}},
		},
		calls: map[string]int{},
	}
	c := NewUnifiedCatalog(reg, src, NewInMemoryEntityLinks())

	obj, err := c.Object(context.Background(), "acme", "zendesk", "tickets")
	if err != nil {
		t.Fatal(err)
	}
	if obj.Name != "tickets" {
		t.Fatalf("want tickets, got %s", obj.Name)
	}
}

type ttlHarness struct {
	c   *UnifiedCatalog
	src *mutableSchemaSource
	now time.Time
}

type mutableSchemaSource struct {
	objects []string
	calls   int
	fail    error
}

func (s *mutableSchemaSource) Schema(_ context.Context, _, source string) (core.Schema, error) {
	s.calls++
	if s.fail != nil {
		return core.Schema{}, s.fail
	}
	sc := core.Schema{SourceID: source}
	for _, o := range s.objects {
		sc.Objects = append(sc.Objects, core.SchemaObject{Name: o, Kind: "table"})
	}
	return sc, nil
}

func newTTLHarness(t *testing.T, ttl time.Duration) *ttlHarness {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "sandbox", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	h := &ttlHarness{src: &mutableSchemaSource{objects: []string{"small"}}, now: time.Date(2026, 11, 5, 0, 0, 0, 0, time.UTC)}
	h.c = NewUnifiedCatalog(reg, h.src, NewInMemoryEntityLinks()).WithTTL(ttl)
	h.c.now = func() time.Time { return h.now }
	return h
}

func (h *ttlHarness) objects(t *testing.T) int {
	t.Helper()
	u, err := h.c.Unified(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	return len(u.Sources[0].Objects)
}

func TestUnifiedCatalog_TTL(t *testing.T) {
	t.Run("a schema change shows after the TTL and not before", func(t *testing.T) {
		h := newTTLHarness(t, 30*time.Second)
		if n := h.objects(t); n != 1 {
			t.Fatalf("first build = %d objects, want 1", n)
		}
		h.src.objects = []string{"small", "later"}
		h.now = h.now.Add(29 * time.Second)
		if n := h.objects(t); n != 1 {
			t.Fatalf("before the TTL = %d objects, want the cached 1", n)
		}
		h.now = h.now.Add(1 * time.Second)
		if n := h.objects(t); n != 2 {
			t.Fatalf("at the TTL = %d objects, want the rebuilt 2", n)
		}
		h.src.objects = []string{"small"}
		h.now = h.now.Add(10 * time.Second)
		if n := h.objects(t); n != 2 {
			t.Fatalf("a rebuild must restart the TTL: got %d objects, want the cached 2", n)
		}
	})

	t.Run("TTL zero never refreshes", func(t *testing.T) {
		h := newTTLHarness(t, 0)
		h.objects(t)
		h.src.objects = []string{"small", "later"}
		h.now = h.now.Add(1000 * time.Hour)
		if n := h.objects(t); n != 1 {
			t.Fatalf("TTL 0 served %d objects after 1000h, want the cached 1", n)
		}
		if h.src.calls != 1 {
			t.Fatalf("schema source called %d times, want 1", h.src.calls)
		}
	})

	t.Run("a negative TTL is no TTL", func(t *testing.T) {
		h := newTTLHarness(t, -time.Second)
		h.objects(t)
		h.now = h.now.Add(time.Hour)
		h.objects(t)
		if h.src.calls != 1 {
			t.Fatalf("schema source called %d times, want 1", h.src.calls)
		}
	})

	t.Run("a failed refresh serves the source's last good objects, marked not fresh", func(t *testing.T) {
		h := newTTLHarness(t, 30*time.Second)
		h.objects(t)
		h.src.fail = core.New(core.SOURCE_UNAVAILABLE, "backend down")
		h.now = h.now.Add(31 * time.Second)
		u, err := h.c.Unified(context.Background(), "acme")
		if err != nil {
			t.Fatalf("a failing source must not fail the build: %v", err)
		}
		if s := u.Sources[0]; len(s.Objects) != 1 || s.Fresh || s.AuthState != AuthStateUnavailable {
			t.Fatalf("failed refresh = %+v, want the last good object, not Fresh, unavailable", s)
		}
		h.src.fail = nil
		h.src.objects = []string{"small", "later"}
		h.now = h.now.Add(31 * time.Second)
		u, err = h.c.Unified(context.Background(), "acme")
		if err != nil || len(u.Sources[0].Objects) != 2 || !u.Sources[0].Fresh {
			t.Fatalf("after recovery = %+v, %v; want 2 objects, Fresh", u.Sources, err)
		}
	})

	t.Run("TTL zero still retries a build that had a failed source", func(t *testing.T) {
		h := newTTLHarness(t, 0)
		h.src.fail = core.New(core.SOURCE_UNAVAILABLE, "backend down")
		if n := h.objects(t); n != 0 {
			t.Fatalf("failed first build = %d objects, want 0", n)
		}
		h.src.fail = nil
		if n := h.objects(t); n != 0 {
			t.Fatalf("inside the retry window = %d objects, want the cached 0", n)
		}
		h.now = h.now.Add(degradedRetry)
		if n := h.objects(t); n != 1 {
			t.Fatalf("after the retry window = %d objects, want 1", n)
		}
	})
}

func TestUnifiedCatalog_StalledSourcesCostOneTimeout(t *testing.T) {
	reg := registry.NewInMemoryConnectorCatalog()
	for _, id := range []string{"a", "b", "c"} {
		_ = reg.Upsert("acme", registry.ConnectorEntry{SourceID: id, AuthState: registry.AuthStateOK})
	}
	c := NewUnifiedCatalog(reg, stallSchemaSource{}, NewInMemoryEntityLinks())
	c.schemaTimeout = 200 * time.Millisecond
	start := time.Now()
	u, err := c.Unified(context.Background(), "acme")
	if err != nil || len(u.Sources) != 3 {
		t.Fatalf("Unified = %d sources, err %v", len(u.Sources), err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("three stalled sources took %v; want about one timeout", d)
	}
}
