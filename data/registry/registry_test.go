package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNewInMemoryRegistryRequiresSeams(t *testing.T) {
	t.Parallel()
	cat := NewInMemoryAdapterCatalog()
	writer := newRecordingSourceWriter()

	if _, err := NewInMemoryRegistry(nil, writer); err == nil {
		t.Fatalf("nil catalog: expected error")
	}
	if _, err := NewInMemoryRegistry(cat, nil); err == nil {
		t.Fatalf("nil writer: expected error")
	}
	var ce *core.Error
	if _, err := NewInMemoryRegistry(nil, writer); !errors.As(err, &ce) {
		t.Fatalf("nil catalog: err = %T want *core.Error", err)
	}
}

func TestRegisterHappyPath(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()

	got, err := h.reg.Register(context.Background(), s)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if got.State != StateActive {
		t.Fatalf("State = %v want StateActive", got.State)
	}
	if got.CreatedAt.IsZero() {
		t.Fatalf("CreatedAt is zero on persisted source")
	}
	if !got.UpdatedAt.Equal(got.CreatedAt) {
		t.Fatalf("UpdatedAt(%v) != CreatedAt(%v) on fresh Register", got.UpdatedAt, got.CreatedAt)
	}
	if !got.DisabledAt.IsZero() {
		t.Fatalf("DisabledAt(%v) want zero on Active row", got.DisabledAt)
	}
	if h.noop.connectCount() != 1 {
		t.Fatalf("Connect count = %d want 1", h.noop.connectCount())
	}
	if h.noop.healthCheckCount() != 1 {
		t.Fatalf("HealthCheck count = %d want 1", h.noop.healthCheckCount())
	}
	reg := h.writer.Registered()
	if len(reg) != 1 {
		t.Fatalf("Registered events = %d want 1", len(reg))
	}
	if reg[0].SourceID != s.ID || reg[0].TenantID != s.Tenant {
		t.Fatalf("event attribution wrong: %+v", reg[0])
	}
	if reg[0].AdapterID != s.AdapterID {
		t.Fatalf("event AdapterID = %v want %v", reg[0].AdapterID, s.AdapterID)
	}
	if reg[0].DisplayName != s.DisplayName {
		t.Fatalf("event DisplayName = %q want %q", reg[0].DisplayName, s.DisplayName)
	}
	if reg[0].Sensitivity != s.Sensitivity.String() {
		t.Fatalf("event Sensitivity = %q want %q", reg[0].Sensitivity, s.Sensitivity.String())
	}
}

func TestRegisterFailsOnConnectFailure(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	bad := newConnectFailAdapter("bad-connect", "0.1", core.New(core.SOURCE_UNAVAILABLE, "unreachable"))
	h.catalog.Set(core.AdapterID("bad-connect"), bad)

	s := goodSource()
	s.AdapterID = core.AdapterID("bad-connect")
	_, err := h.reg.Register(context.Background(), s)
	if err == nil {
		t.Fatal("Register: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("err code = %v want SOURCE_UNAVAILABLE", ce)
	}
	if bad.connectCount() != 1 {
		t.Fatalf("Connect count = %d want 1", bad.connectCount())
	}
	if h.writer.totalCount() != 0 {
		t.Fatalf("audit events = %d want 0 on probe failure", h.writer.totalCount())
	}
	if got := h.reg.ListActive(context.Background(), s.Tenant); len(got) != 0 {
		t.Fatalf("ListActive after failed register = %d want 0", len(got))
	}
}

func TestRegisterFailsOnHealthCheckFailure(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	bad := newHealthFailAdapter("bad-health", "0.1", core.New(core.SOURCE_UNAVAILABLE, "degraded"))
	h.catalog.Set(core.AdapterID("bad-health"), bad)

	s := goodSource()
	s.AdapterID = core.AdapterID("bad-health")
	_, err := h.reg.Register(context.Background(), s)
	if err == nil {
		t.Fatal("Register: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("err code = %v want SOURCE_UNAVAILABLE", ce)
	}
	if bad.connectCount() != 1 || bad.healthCheckCount() != 1 {
		t.Fatalf("probe counts: connect=%d health=%d (want 1,1)", bad.connectCount(), bad.healthCheckCount())
	}
	if h.writer.totalCount() != 0 {
		t.Fatalf("audit events = %d want 0", h.writer.totalCount())
	}
}

func TestRegisterFailsOnUnknownAdapter(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	s.AdapterID = core.AdapterID("never-installed")

	_, err := h.reg.Register(context.Background(), s)
	if err == nil {
		t.Fatal("Register: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("err code = %v want SCHEMA_NOT_FOUND", ce)
	}
	if h.noop.connectCount() != 0 {
		t.Fatalf("noop Connect called %d times on catalog miss", h.noop.connectCount())
	}
	if h.writer.totalCount() != 0 {
		t.Fatalf("audit events = %d want 0", h.writer.totalCount())
	}
}

func TestRegisterFailsOnInvalidSource(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	s.Tenant = ""

	_, err := h.reg.Register(context.Background(), s)
	if err == nil {
		t.Fatal("Register: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err code = %v want INVALID_QUERY", ce)
	}
	if h.noop.connectCount() != 0 {
		t.Fatalf("noop Connect called %d times on invalid source", h.noop.connectCount())
	}
}

func TestRegisterRejectsDuplicateID(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()

	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("first Register: %v", err)
	}
	_, err := h.reg.Register(context.Background(), s)
	if err == nil {
		t.Fatal("second Register: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err code = %v want INVALID_QUERY", ce)
	}
	if got := len(h.writer.Registered()); got != 1 {
		t.Fatalf("Registered events = %d want 1", got)
	}
}

func TestRegisterEnforcesCardinalityCap(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t, WithCardinalityCap(CardinalityCap{Cap: 2}))
	mk := func(tenant, id string) Source {
		s := goodSource()
		s.Tenant = tenant
		s.ID = id
		return s
	}

	if _, err := h.reg.Register(context.Background(), mk("tenant-a", "s1")); err != nil {
		t.Fatalf("Register s1: %v", err)
	}
	if _, err := h.reg.Register(context.Background(), mk("tenant-a", "s2")); err != nil {
		t.Fatalf("Register s2: %v", err)
	}
	_, err := h.reg.Register(context.Background(), mk("tenant-a", "s3"))
	if err == nil {
		t.Fatal("Register s3: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.QUERY_TOO_EXPENSIVE {
		t.Fatalf("err code = %v want QUERY_TOO_EXPENSIVE", ce)
	}

	if _, err := h.reg.Register(context.Background(), mk("tenant-b", "s1")); err != nil {
		t.Fatalf("Register tenant-b/s1: %v", err)
	}
}

func TestCardinalityAlertOnApproach(t *testing.T) {
	t.Parallel()
	type call struct {
		tenant       string
		current, cap int
	}
	var (
		mu    sync.Mutex
		calls []call
	)
	cap := CardinalityCap{
		Cap: 10,
		OnApproach: func(tenant string, current, capArg int) {
			mu.Lock()
			defer mu.Unlock()
			calls = append(calls, call{tenant, current, capArg})
		},
	}
	h := newTestRegistry(t, WithCardinalityCap(cap))

	for i := 0; i < 10; i++ {
		s := goodSource()
		s.ID = "s-" + strconv.Itoa(i)
		if _, err := h.reg.Register(context.Background(), s); err != nil {
			t.Fatalf("Register %s: %v", s.ID, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("OnApproach fired %d times want 1: %+v", len(calls), calls)
	}
	got := calls[0]
	if got.tenant != "tenant-a" || got.cap != 10 || got.current != 8 {
		t.Fatalf("OnApproach call = %+v want {tenant-a 8 10}", got)
	}
}

func TestUpdateHappyPath(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	registered, err := h.reg.Register(context.Background(), s)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	mod := registered
	mod.DisplayName = "Renamed Source"
	got, err := h.reg.Update(context.Background(), mod)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if got.DisplayName != "Renamed Source" {
		t.Fatalf("DisplayName = %q want Renamed Source", got.DisplayName)
	}
	if !got.CreatedAt.Equal(registered.CreatedAt) {
		t.Fatalf("CreatedAt drifted: was %v now %v", registered.CreatedAt, got.CreatedAt)
	}
	if !got.UpdatedAt.After(registered.UpdatedAt) {
		t.Fatalf("UpdatedAt did not advance: was %v now %v", registered.UpdatedAt, got.UpdatedAt)
	}

	updates := h.writer.Updated()
	if len(updates) != 1 {
		t.Fatalf("Updated events = %d want 1", len(updates))
	}
	cf := updates[0].ChangedFields
	if len(cf) != 1 || cf[0] != "display_name" {
		t.Fatalf("ChangedFields = %v want [display_name]", cf)
	}
}

func TestUpdateRejectsMissing(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	s.ID = "never-registered"

	_, err := h.reg.Update(context.Background(), s)
	if err == nil {
		t.Fatal("Update: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("err code = %v want SCHEMA_NOT_FOUND", ce)
	}
	if h.writer.totalCount() != 0 {
		t.Fatalf("audit events = %d want 0", h.writer.totalCount())
	}
}

func TestUpdateRejectsTenantMismatch(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}

	bad := s
	bad.Tenant = "tenant-other"
	_, err := h.reg.Update(context.Background(), bad)
	if err == nil {
		t.Fatal("Update: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err code = %v want INVALID_QUERY", ce)
	}
}

func TestDisableEmitsRemovedEvent(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := h.reg.Disable(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disable: %v", err)
	}
	rem := h.writer.Removed()
	if len(rem) != 1 {
		t.Fatalf("Removed events = %d want 1", len(rem))
	}
	if rem[0].SourceID != s.ID || rem[0].TenantID != s.Tenant {
		t.Fatalf("Removed attribution wrong: %+v", rem[0])
	}
}

func TestDisableTransitionsState(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := h.reg.Disable(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disable: %v", err)
	}
	got, err := h.reg.Get(context.Background(), s.Tenant, s.ID)
	if err != nil {
		t.Fatalf("Get after Disable: %v", err)
	}
	if got.State != StateDisabled {
		t.Fatalf("State = %v want StateDisabled", got.State)
	}
	if got.DisabledAt.IsZero() {
		t.Fatalf("DisabledAt is zero on disabled row")
	}
	if active := h.reg.ListActive(context.Background(), s.Tenant); len(active) != 0 {
		t.Fatalf("ListActive returned %d rows post-Disable", len(active))
	}
}

func TestDisableRejectsMissing(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	err := h.reg.Disable(context.Background(), "tenant-a", "never")
	if err == nil {
		t.Fatal("Disable: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("err code = %v want SCHEMA_NOT_FOUND", ce)
	}
	if h.writer.totalCount() != 0 {
		t.Fatalf("audit events = %d want 0", h.writer.totalCount())
	}
}

func TestResolveReturnsActiveSource(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	rr := NewRegistryResolver(h.reg)

	resolved1, err := rr.Resolve(context.Background(), s.Tenant, s.ID)
	if err != nil {
		t.Fatalf("Resolve 1: %v", err)
	}
	if resolved1.Adapter == nil || resolved1.Connection == nil {
		t.Fatalf("Resolve returned nil Adapter / Connection: %+v", resolved1)
	}
	if resolved1.Adapter.ID() != s.AdapterID {
		t.Fatalf("resolved.AdapterID = %v want %v", resolved1.Adapter.ID(), s.AdapterID)
	}
	resolved2, err := rr.Resolve(context.Background(), s.Tenant, s.ID)
	if err != nil {
		t.Fatalf("Resolve 2: %v", err)
	}
	if resolved1.Connection.ID() == resolved2.Connection.ID() {
		t.Fatalf("Resolve returned same Connection.ID twice (%q); expected fresh connection per call", resolved1.Connection.ID())
	}
}

func TestResolveRejectsDisabledImmediately(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := h.reg.Disable(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disable: %v", err)
	}

	rr := NewRegistryResolver(h.reg)
	_, err := rr.Resolve(context.Background(), s.Tenant, s.ID)
	if err == nil {
		t.Fatal("Resolve after Disable: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("err code = %v want SCHEMA_NOT_FOUND", ce)
	}
}

func TestResolveRejectsRemovedAfterGrace(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := h.reg.Disable(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disable: %v", err)
	}

	h.advance(DefaultSoftDeleteGrace + time.Minute)
	swept := h.reg.SweepExpired(context.Background())
	if swept != 1 {
		t.Fatalf("SweepExpired returned %d want 1", swept)
	}

	_, err := h.reg.Get(context.Background(), s.Tenant, s.ID)
	if err == nil {
		t.Fatal("Get after sweep: want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.SCHEMA_NOT_FOUND {
		t.Fatalf("err code = %v want SCHEMA_NOT_FOUND", ce)
	}
}

func TestSweepExpiredDoesNotTouchActive(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	a := goodSource()
	a.ID = "s-active"
	b := goodSource()
	b.ID = "s-disabled"
	if _, err := h.reg.Register(context.Background(), a); err != nil {
		t.Fatalf("Register a: %v", err)
	}
	if _, err := h.reg.Register(context.Background(), b); err != nil {
		t.Fatalf("Register b: %v", err)
	}
	if err := h.reg.Disable(context.Background(), b.Tenant, b.ID); err != nil {
		t.Fatalf("Disable b: %v", err)
	}

	h.advance(DefaultSoftDeleteGrace + time.Minute)
	swept := h.reg.SweepExpired(context.Background())
	if swept != 1 {
		t.Fatalf("SweepExpired returned %d want 1", swept)
	}
	if _, err := h.reg.Get(context.Background(), a.Tenant, a.ID); err != nil {
		t.Fatalf("Active row gone after sweep: %v", err)
	}
	if _, err := h.reg.Get(context.Background(), b.Tenant, b.ID); err == nil {
		t.Fatal("Disabled row survived sweep")
	}
}

func TestSweepExpiredEmitsNoAudit(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := h.reg.Disable(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disable: %v", err)
	}
	before := h.writer.totalCount()

	h.advance(DefaultSoftDeleteGrace + time.Minute)
	if swept := h.reg.SweepExpired(context.Background()); swept != 1 {
		t.Fatalf("SweepExpired returned %d want 1", swept)
	}
	if h.writer.totalCount() != before {
		t.Fatalf("audit count drifted across sweep: was %d now %d", before, h.writer.totalCount())
	}
}

func TestSweepExpiredHonoursGraceWindow(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t, WithSoftDeleteGrace(24*time.Hour))
	s := goodSource()
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := h.reg.Disable(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disable: %v", err)
	}
	h.advance(1 * time.Hour)
	if swept := h.reg.SweepExpired(context.Background()); swept != 0 {
		t.Fatalf("SweepExpired (early) returned %d want 0", swept)
	}
	if _, err := h.reg.Get(context.Background(), s.Tenant, s.ID); err != nil {
		t.Fatalf("Disabled row prematurely deleted: %v", err)
	}
}

func TestConcurrentRegister(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	const N = 32
	var wg sync.WaitGroup
	wg.Add(N)
	errs := make([]error, N)
	for i := 0; i < N; i++ {
		i := i
		go func() {
			defer wg.Done()
			s := goodSource()
			s.Tenant = "tenant-c-" + strconv.Itoa(i)
			s.ID = "s-c-" + strconv.Itoa(i)
			_, errs[i] = h.reg.Register(context.Background(), s)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("Register[%d]: %v", i, err)
		}
	}
	if got := len(h.writer.Registered()); got != N {
		t.Fatalf("Registered events = %d want %d", got, N)
	}
}

func TestRegisterStoresDefensiveCopy(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	s.Options = map[string]string{"flag": "before"}
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	s.Options["flag"] = "after"
	s.DisplayName = "mutated-after-register"

	stored, err := h.reg.Get(context.Background(), s.Tenant, s.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if stored.Options["flag"] != "before" {
		t.Fatalf("Options bled: stored=%q want before", stored.Options["flag"])
	}
	if stored.DisplayName == "mutated-after-register" {
		t.Fatalf("DisplayName bled: stored=%q", stored.DisplayName)
	}
}

func TestAuditEventOmitsSecretRef(t *testing.T) {
	t.Parallel()
	h := newTestRegistry(t)
	s := goodSource()
	if s.SecretRef == "" {
		t.Fatalf("goodSource missing SecretRef precondition")
	}
	if _, err := h.reg.Register(context.Background(), s); err != nil {
		t.Fatalf("Register: %v", err)
	}
	events := h.writer.Registered()
	if len(events) != 1 {
		t.Fatalf("Registered events = %d want 1", len(events))
	}
	raw, err := json.Marshal(events[0])
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if bytes.Contains(raw, []byte(s.SecretRef)) {
		t.Fatalf("audit event leaks SecretRef %q in %s", s.SecretRef, raw)
	}
}
