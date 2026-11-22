package federation

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

const parcelTwoSourceYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
      hr:
        operations:
          - verb: read
            tables: [contacts]
`

const parcelApprovalYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            approval_required:
              - op.verb == "read"
      hr:
        operations:
          - verb: read
            tables: [contacts]
`

const parcelDenyCRMYAML = `
schema_version: 1
agents:
  reader:
    deny:
      - source: crm
        reason: blocked
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
      hr:
        operations:
          - verb: read
            tables: [contacts]
`

const parcelRateLimitYAML = `
schema_version: 1
agents:
  reader:
    rate_limits:
      reads_per_min: 1
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
`

func buildParcelGate(t *testing.T, yaml string, opts ...policy.EngineOption) (*policy.Service, ed25519.PrivateKey) {
	t.Helper()
	clk := policy.NewFakeClock(time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC))
	pol, err := policy.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pol = pol.AssignRuleIDs()
	bundle := policy.NewBundleFromPolicy("acme", pol, []byte(yaml), "v1")
	bundle.Role = "reader"
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	all := append([]policy.EngineOption{
		policy.WithCELEnv(env),
		policy.WithEngineClock(clk),
		policy.WithApprovalBridge(policy.NewApprovalBridge(nopConsole{}, clk)),
	}, opts...)
	eng, err := policy.NewEngine(bundle, all...)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(
		policy.WithServiceEngine(eng),
		policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"),
		policy.WithServiceApprovals(policy.NewApprovalBridge(nopConsole{}, clk)),
		policy.WithServiceAuditor(policy.NewAuditor(nopAuditSink{}, nil, nil, nil, clk)),
		policy.WithServiceClock(clk),
	)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	republish(t, svc, priv, yaml, "v1")
	return svc, priv
}

func republish(t *testing.T, svc *policy.Service, priv ed25519.PrivateKey, yaml, version string) {
	t.Helper()
	canon, err := policy.Canonicalise([]byte(yaml))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	sig := policy.Sign(canon, priv)
	if _, err := svc.Publish(context.Background(), canon, sig, "op-1", "acme", "reader", version, "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func newParcelCatalog(t *testing.T, links ...catalog.EntityLink) *catalog.UnifiedCatalog {
	t.Helper()
	entityLinks := catalog.NewInMemoryEntityLinks()
	for _, l := range links {
		if err := entityLinks.Put("acme", l); err != nil {
			t.Fatal(err)
		}
	}
	return newParcelCatalogWithStore(t, entityLinks)
}

func newParcelCatalogWithStore(t *testing.T, links catalog.EntityLinks) *catalog.UnifiedCatalog {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	for _, s := range []string{"crm", "hr"} {
		if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: s, AuthState: registry.AuthStateOK}); err != nil {
			t.Fatal(err)
		}
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}, {Name: "ssn"}}},
		}},
		"hr": {SourceID: "hr", Objects: []core.SchemaObject{
			{Name: "contacts", Kind: "table", Columns: []core.SchemaColumn{{Name: "id"}, {Name: "name"}, {Name: "ssn"}}},
		}},
	}}
	return catalog.NewUnifiedCatalog(reg, src, links)
}

func parcelDeps(source string, rows [][]any) LegDeps {
	return LegDeps{
		Adapter: &stubAdapter{cols: []string{"id", "name"}, rows: rows},
		Conn:    fakeConn{},
		Region:  residency.Region("us-east-1"),
		Op:      policy.Operation{Verb: policy.VerbRead, Source: source, Table: "contacts"},
		Caller:  readerCaller(),
		Meta:    testMeta(),
	}
}

func testSealer(t *testing.T) *parcel.Sealer {
	t.Helper()
	s, err := parcel.NewSealer(testKey("parcel-test-sealer-key-32-bytes!"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type parcelFixture struct {
	f      *Federator
	svc    *policy.Service
	priv   ed25519.PrivateKey
	sealer *parcel.Sealer
}

func newParcelFixture(t *testing.T, yaml string, opts ...policy.EngineOption) parcelFixture {
	t.Helper()
	return newParcelFixtureWithBounds(t, yaml, DefaultBounds(), opts...)
}

func newParcelFixtureWithBounds(t *testing.T, yaml string, bounds Bounds, opts ...policy.EngineOption) parcelFixture {
	t.Helper()
	svc, priv := buildParcelGate(t, yaml, opts...)
	cat := newParcelCatalog(t)
	deps := mapDeps{
		"crm": parcelDeps("crm", [][]any{{"1", "alice"}, {"2", "bob"}}),
		"hr":  parcelDeps("hr", [][]any{{"1", "alice-hr"}, {"2", "bob-hr"}}),
	}
	sealer := testSealer(t)
	f := NewFederator(
		NewPlanner(cat, bounds),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: audit.NewInMemSink()},
		deps,
		cat,
		bounds,
		WithParcelSealer(sealer),
	)
	return parcelFixture{f: f, svc: svc, priv: priv, sealer: sealer}
}

func newParcelFixtureWithLink(t *testing.T, yaml string, link catalog.EntityLink) parcelFixture {
	t.Helper()
	bounds := DefaultBounds()
	svc, priv := buildParcelGate(t, yaml)
	cat := newParcelCatalog(t, link)
	deps := mapDeps{
		"crm": parcelDeps("crm", [][]any{{"1", "alice"}, {"2", "bob"}}),
		"hr":  parcelDeps("hr", [][]any{{"1", "alice-hr"}, {"2", "bob-hr"}}),
	}
	sealer := testSealer(t)
	f := NewFederator(
		NewPlanner(cat, bounds),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: audit.NewInMemSink()},
		deps,
		cat,
		bounds,
		WithParcelSealer(sealer),
	)
	return parcelFixture{f: f, svc: svc, priv: priv, sealer: sealer}
}

type flakyEntityLinks struct {
	link  catalog.EntityLink
	calls int
}

func (f *flakyEntityLinks) Get(tenant, name string) (catalog.EntityLink, error) {
	f.calls++
	if f.calls > 1 {
		return catalog.EntityLink{}, core.New(core.SCHEMA_NOT_FOUND, "EntityLink not found")
	}
	return f.link, nil
}

func newParcelFixtureWithFlakyLink(t *testing.T, yaml string, link catalog.EntityLink) parcelFixture {
	t.Helper()
	bounds := DefaultBounds()
	svc, priv := buildParcelGate(t, yaml)
	cat := newParcelCatalogWithStore(t, &flakyEntityLinks{link: link})
	deps := mapDeps{
		"crm": parcelDeps("crm", [][]any{{"1", "alice"}, {"2", "bob"}}),
		"hr":  parcelDeps("hr", [][]any{{"1", "alice-hr"}, {"2", "bob-hr"}}),
	}
	sealer := testSealer(t)
	f := NewFederator(
		NewPlanner(cat, bounds),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: audit.NewInMemSink()},
		deps,
		cat,
		bounds,
		WithParcelSealer(sealer),
	)
	return parcelFixture{f: f, svc: svc, priv: priv, sealer: sealer}
}

type redefinedEntityLinks struct {
	first, second catalog.EntityLink
	calls         int
}

func (r *redefinedEntityLinks) Get(tenant, name string) (catalog.EntityLink, error) {
	r.calls++
	if r.calls == 1 {
		return r.first, nil
	}
	return r.second, nil
}

func newParcelFixtureWithRedefinedLink(t *testing.T, yaml string, first, second catalog.EntityLink) parcelFixture {
	t.Helper()
	bounds := DefaultBounds()
	svc, priv := buildParcelGate(t, yaml)
	cat := newParcelCatalogWithStore(t, &redefinedEntityLinks{first: first, second: second})
	deps := mapDeps{
		"crm": parcelDeps("crm", [][]any{{"1", "alice"}, {"2", "bob"}}),
		"hr":  parcelDeps("hr", [][]any{{"1", "alice-hr"}, {"2", "bob-hr"}}),
	}
	sealer := testSealer(t)
	f := NewFederator(
		NewPlanner(cat, bounds),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: audit.NewInMemSink()},
		deps,
		cat,
		bounds,
		WithParcelSealer(sealer),
	)
	return parcelFixture{f: f, svc: svc, priv: priv, sealer: sealer}
}

func agentPrincipal(agentID string, sources ...string) agent.Principal {
	return agent.Principal{Tenant: "acme", AgentID: agentID, Scope: agent.Scope{Sources: sources}}
}

func ambiguousPrincipal() agent.Principal {
	return agent.Principal{Tenant: "acme", AgentID: "agent-1"}
}

func crmQuery() FederatedQuery {
	return FederatedQuery{Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}}}}
}

func crmHrQuery() FederatedQuery {
	return FederatedQuery{Targets: []Target{
		{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}},
		{Source: "hr", Object: "contacts", Fields: []string{"id", "name"}},
	}}
}

func TestAccessTargetMapping_RoundTrip(t *testing.T) {
	targets := []Target{
		{Source: "crm", Object: "contacts", Fields: []string{"id", "name"}, Predicates: eq("status", "open")},
		{Source: "hr", Object: "contacts", Fields: []string{"id"}},
	}
	accesses := accessesFromTargets(targets, 42)
	if len(accesses) != 2 {
		t.Fatalf("want 2 accesses, got %d", len(accesses))
	}
	for _, a := range accesses {
		if a.Limit != 42 {
			t.Fatalf("Limit not stamped from query: %+v", a)
		}
		if a.Schema != "" || a.Residual != nil {
			t.Fatalf("Schema/Residual must stay zero (never derived from Target): %+v", a)
		}
	}
	if accesses[0].Source != "crm" || accesses[0].Table != "contacts" || accesses[0].Columns[0] != "id" {
		t.Fatalf("mapping wrong: %+v", accesses[0])
	}
	if accesses[0].Filter.Root.Op != core.FilterOpEq {
		t.Fatalf("Filter not carried over: %+v", accesses[0].Filter)
	}

	rebuilt, _, limit := targetsFromAccesses(accesses, nil)
	if limit != 42 {
		t.Fatalf("want limit 42, got %d", limit)
	}
	if len(rebuilt) != 2 || rebuilt[0].Source != "crm" || rebuilt[0].Object != "contacts" {
		t.Fatalf("rebuilt targets wrong: %+v", rebuilt)
	}
	if rebuilt[1].Object != "contacts" || len(rebuilt[1].Fields) != 1 {
		t.Fatalf("rebuilt targets wrong: %+v", rebuilt[1])
	}
}

func TestTargetsFromAccesses_LimitIsMin(t *testing.T) {
	accesses := parcel.AccessSet{
		{Source: "crm", Table: "contacts", Limit: 5},
		{Source: "hr", Table: "contacts", Limit: 50},
	}
	_, _, limit := targetsFromAccesses(accesses, nil)
	if limit != 5 {
		t.Fatalf("want min(5,50)=5, got %d", limit)
	}
}

func TestTargetsFromAccesses_NonPositiveLimitNeverWinsTheMinimum(t *testing.T) {
	for _, wide := range []int{0, -1} {
		narrow := parcel.Access{Source: "hr", Table: "contacts", Limit: 50}
		unbounded := parcel.Access{Source: "crm", Table: "contacts", Limit: wide}
		for _, order := range []parcel.AccessSet{
			{unbounded, narrow},
			{narrow, unbounded},
		} {
			if _, _, limit := targetsFromAccesses(order, nil); limit != 50 {
				t.Fatalf("Limit %d (=unbounded) won the minimum over 50 in order %+v: got %d", wide, order, limit)
			}
		}
	}
}

func TestTargetsFromAccesses_DedupesSameSourceDifferentLimit(t *testing.T) {
	accesses := parcel.AccessSet{
		{Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 5},
		{Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 50},
	}
	targets, _, limit := targetsFromAccesses(accesses, nil)
	if len(targets) != 1 {
		t.Fatalf("want 1 deduped target, got %d: %+v", len(targets), targets)
	}
	if limit != 5 {
		t.Fatalf("want min(5,50)=5, got %d", limit)
	}
}

func TestAccessesFromTargets_ColumnsAreSorted(t *testing.T) {
	accesses := accessesFromTargets([]Target{
		{Source: "crm", Object: "contacts", Fields: []string{"name", "email", "id"}},
	}, 10)
	want := []string{"email", "id", "name"}
	if len(accesses) != 1 || !reflect.DeepEqual(accesses[0].Columns, want) {
		t.Fatalf("want sorted Columns %v, got %+v", want, accesses)
	}
}

func TestAccessesFromTargets_DoesNotMutateCallerFields(t *testing.T) {
	fields := []string{"name", "id"}
	targets := []Target{{Source: "crm", Object: "contacts", Fields: fields}}
	_ = accessesFromTargets(targets, 10)
	if !reflect.DeepEqual(fields, []string{"name", "id"}) {
		t.Fatalf("caller's Fields slice was mutated: %v", fields)
	}
}

func TestTargetsFromAccesses_DifferentFilterValueNotDeduped(t *testing.T) {
	accesses := parcel.AccessSet{
		{Source: "crm", Table: "contacts", Columns: []string{"id"}, Filter: eq("status", "open"), Limit: 10},
		{Source: "crm", Table: "contacts", Columns: []string{"id"}, Filter: eq("status", "closed"), Limit: 10},
	}
	targets, _, _ := targetsFromAccesses(accesses, nil)
	if len(targets) != 2 {
		t.Fatalf("want 2 distinct targets (different filter values), got %d: %+v", len(targets), targets)
	}
}

func TestTargetsFromAccesses_CarriesLinksThrough(t *testing.T) {
	accesses := parcel.AccessSet{
		{Source: "crm", Table: "contacts", Columns: []string{"id"}, Limit: 5},
		{Source: "crm", Table: "contacts", Columns: []string{"id"}, Limit: 50},
		{Source: "hr", Table: "contacts", Columns: []string{"id"}, Limit: 50},
	}
	links := []parcel.Link{{
		Name: "crm-hr", LeftSource: "crm", LeftField: "id",
		RightSource: "hr", RightField: "id",
	}}
	targets, gotLinks, limit := targetsFromAccesses(accesses, links)
	if limit != 5 {
		t.Fatalf("want min limit 5, got %d", limit)
	}
	if len(targets) != 2 {
		t.Fatalf("want the crm pair collapsed to 2 targets, got %d: %+v", len(targets), targets)
	}
	targeted := map[string]bool{}
	for _, tg := range targets {
		targeted[tg.Source] = true
	}
	if !targeted["crm"] || !targeted["hr"] {
		t.Fatalf("the dedupe stranded a link side: %+v", targets)
	}
	want := []catalog.EntityLink{{
		Name: "crm-hr", LeftSource: "crm", LeftField: "id",
		RightSource: "hr", RightField: "id",
	}}
	if !reflect.DeepEqual(gotLinks, want) {
		t.Fatalf("links altered in transit: got %+v, want %+v", gotLinks, want)
	}

	if _, none, _ := targetsFromAccesses(accesses, nil); none != nil {
		t.Fatalf("no links in must be nil out, got %+v", none)
	}
}

func TestAccessIdentifiers_EmptyTableFallsBackToSource(t *testing.T) {
	ids := accessIdentifiers(parcel.AccessSet{
		{Source: "crm", Table: "contacts"},
		{Source: "s3-bucket"},
	})
	if ids != "crm.contacts,s3-bucket" {
		t.Fatalf("want %q, got %q", "crm.contacts,s3-bucket", ids)
	}
}

func TestParcelPreconditions_FailClosed(t *testing.T) {
	sealer := testSealer(t)
	gate := &policy.Gate{}
	planner := &Planner{}
	cases := []struct {
		name string
		f    *Federator
	}{
		{"nil federator", nil},
		{"nil sealer", &Federator{}},
		{"nil gate", &Federator{sealer: sealer}},
		{"nil planner", &Federator{sealer: sealer, gov: Governors{Gate: gate}}},
		{"zero bounds", &Federator{sealer: sealer, gov: Governors{Gate: gate}, planner: planner}},
		{"negative ttl", &Federator{sealer: sealer, gov: Governors{Gate: gate}, planner: planner,
			bounds: Bounds{ParcelMaxHop: 3, ParcelTTL: -1}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantCode(t, parcelPreconditions(context.Background(), tc.f, "issue"), core.FEATURE_DISABLED)
		})
	}
}

func TestParcelOps_NilSealerFeatureDisabled(t *testing.T) {
	f, _, _, _ := newTestFederator(t)
	p := operatorPrincipal("acme")

	_, err := f.Issue(context.Background(), p, meetingsQuery())
	wantCode(t, err, core.FEATURE_DISABLED)

	_, err = f.Handoff(context.Background(), p, []string{"whatever"}, "agent-2")
	wantCode(t, err, core.FEATURE_DISABLED)

	_, err = f.Open(context.Background(), p, "whatever")
	wantCode(t, err, core.FEATURE_DISABLED)
}

func TestParcelOps_NilFederator_NoPanic(t *testing.T) {
	var f *Federator
	p := operatorPrincipal("acme")

	_, err := f.Issue(context.Background(), p, meetingsQuery())
	wantCode(t, err, core.FEATURE_DISABLED)

	_, err = f.Handoff(context.Background(), p, []string{"whatever"}, "agent-2")
	wantCode(t, err, core.FEATURE_DISABLED)

	_, err = f.Open(context.Background(), p, "whatever")
	wantCode(t, err, core.FEATURE_DISABLED)
}

func TestDefaultBounds_ParcelDefaultsMatchTheDesign(t *testing.T) {
	b := DefaultBounds()
	if b.ParcelMaxHop != 2 {
		t.Errorf("ParcelMaxHop = %d, want 2", b.ParcelMaxHop)
	}
	if b.ParcelTTL != 5*time.Minute {
		t.Errorf("ParcelTTL = %s, want 5m", b.ParcelTTL)
	}
}

func TestIssue_LinkedQueryRefusalIsGone(t *testing.T) {
	needle := "parcel: linked queries cannot be" + " parcelled"
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("Glob matched no files — test would pass vacuously")
	}
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", f, err)
		}
		if strings.Contains(string(src), needle) {
			t.Fatalf("the deleted linked-query refusal must not be reintroduced (found in %s)", f)
		}
	}
}

func TestSelfJoinLink_RefusedByValidateDirectly(t *testing.T) {
	sealer := testSealer(t)
	selfJoin := catalog.EntityLink{Name: "self", LeftSource: "crm", LeftField: "id", RightSource: "crm", RightField: "name"}
	pc := parcel.Parcel{
		V:        parcel.Version,
		Tenant:   "acme",
		Bearer:   "agent-1",
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts"}},
		Links:    parcelLinksFrom([]catalog.EntityLink{selfJoin}),
		Hop:      0,
		Exp:      time.Now().Add(time.Hour),
	}
	wire, err := sealer.Seal(pc)
	if !errors.Is(err, parcel.ErrSelfJoinLink) {
		t.Fatalf("Seal error = %v, want ErrSelfJoinLink", err)
	}
	if wire != "" {
		t.Fatalf("refused Seal must return no wire, got %q", wire)
	}
}
