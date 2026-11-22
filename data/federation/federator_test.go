package federation

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
)

type stubAdapter struct {
	countingAdapter
	cols    []string
	rows    [][]any
	lastCtx atomic.Value
}

func (a *stubAdapter) Stream(ctx context.Context, _ core.Connection, _ core.Query) (core.ResultStream, error) {
	a.streamCalls.Add(1)
	a.lastCtx.Store(ctxBox{ctx})
	return &fakeStream{cols: a.cols, rows: a.rows}, nil
}

type ctxBox struct{ ctx context.Context }

type mapDeps map[string]LegDeps

func (m mapDeps) LegDeps(_ context.Context, _, source string) (LegDeps, error) {
	d, ok := m[source]
	if !ok {
		return LegDeps{}, core.New(core.SOURCE_UNAVAILABLE, "no deps for "+source)
	}
	return d, nil
}

func newTestCatalog(t *testing.T) *catalog.UnifiedCatalog {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "zendesk", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "gcalendar", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"zendesk": {SourceID: "zendesk", Objects: []core.SchemaObject{
			{Name: "tickets", Kind: "table", Columns: []core.SchemaColumn{{Name: "status"}, {Name: "cust_id"}, {Name: "id"}}},
		}},
		"gcalendar": {SourceID: "gcalendar", Objects: []core.SchemaObject{
			{Name: "events", Kind: "table"},
		}},
	}}
	links := catalog.NewInMemoryEntityLinks()
	if err := links.Put("acme", catalog.EntityLink{Name: "customer", LeftSource: "zendesk", LeftField: "cust_id", RightSource: "gcalendar", RightField: "cust_id"}); err != nil {
		t.Fatal(err)
	}
	return catalog.NewUnifiedCatalog(reg, src, links)
}

func dayFromNow(offset int) string {
	return time.Now().UTC().AddDate(0, 0, offset).Format(time.RFC3339)
}

func newTestFederator(t *testing.T) (*Federator, *fakeLineage, *fakeAudit, mapDeps) {
	t.Helper()
	return newTestFederatorWithPolicy(t, allowYAML)
}

func newTestFederatorWithPolicy(t *testing.T, yaml string) (*Federator, *fakeLineage, *fakeAudit, mapDeps) {
	t.Helper()
	gate, svc := buildGate(t, yaml)
	cat := newTestCatalog(t)
	le, as := &fakeLineage{}, &fakeAudit{}

	zendesk := &stubAdapter{
		cols: []string{"cust_id", "id", "status"},
		rows: [][]any{{"1", "t1", "open"}, {"2", "t2", "open"}, {"3", "t3", "open"}},
	}
	gcalendar := &stubAdapter{
		cols: []string{"cust_id", "ev", "meeting_date"},
		rows: [][]any{{"1", "e1", dayFromNow(-2)}, {"2", "e2", dayFromNow(-30)}},
	}
	deps := mapDeps{}
	for source, ad := range map[string]*stubAdapter{"zendesk": zendesk, "gcalendar": gcalendar} {
		deps[source] = LegDeps{
			Adapter: ad,
			Conn:    fakeConn{},
			Region:  residency.Region("us-east-1"),
			Op:      readOpFor(source),
			Caller:  readerCaller(),
			Meta:    testMeta(),
		}
	}

	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: le, Audit: as},
		deps,
		cat,
		DefaultBounds(),
	)
	return f, le, as, deps
}

func meetingsQuery() FederatedQuery {
	return FederatedQuery{
		Targets: []Target{
			{Source: "zendesk", Object: "tickets", Predicates: eq("status", "open"), Fields: []string{"cust_id", "id", "status"}},
			{Source: "gcalendar", Object: "events", Predicates: gt("meeting_date", dayFromNow(-7)), Fields: []string{"cust_id", "ev"}},
		},
		Links: []LinkRef{{Name: "customer"}},
	}
}

func TestFederator_EndToEnd(t *testing.T) {
	f, le, as, _ := newTestFederator(t)
	res, err := f.Query(context.Background(), operatorPrincipal("acme"), meetingsQuery())
	if err != nil {
		t.Fatal(err)
	}
	if res.RowCount != 1 || len(res.Records) != 1 {
		t.Fatalf("want exactly the fresh-meeting customer, got %+v", res.Records)
	}
	rec := res.Records[0]
	if rec.Fields["id"] != "t1" || rec.Fields["gcalendar__ev"] != "e1" {
		t.Fatalf("join wrong: %+v", rec.Fields)
	}
	if res.JoinedRightSource != "gcalendar" {
		t.Fatalf("JoinedRightSource = %q, want gcalendar", res.JoinedRightSource)
	}
	for _, r := range res.Records {
		if r.Fields["id"] == "t2" {
			t.Fatal("stale-meeting customer must be filtered out")
		}
	}
	if len(res.Sources) != 2 {
		t.Fatalf("both sources must be listed, got %v", res.Sources)
	}
	if res.LineageID == "" || res.ContentSHA == "" {
		t.Fatal("lineage id and content sha required")
	}
	if le.count != 1 || len(le.last.DerivedFrom) != 2 {
		t.Fatalf("want ONE lineage graph over both legs, got count=%d", le.count)
	}
	if as.count != 1 || !strings.HasPrefix(string(as.last.Payload), res.ContentSHA+" ") {
		t.Fatalf("want ONE audit headed by the merged sha, got count=%d payload=%q", as.count, as.last.Payload)
	}
	if !strings.Contains(string(as.last.Payload), "lineage="+res.LineageID) {
		t.Fatalf("audit record must name the lineage graph it belongs to, got %q", as.last.Payload)
	}
}

const zendeskOnlyYAML = `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
`

func TestFederator_GateDenyFailsWholeQuery(t *testing.T) {
	f, le, as, _ := newTestFederatorWithPolicy(t, zendeskOnlyYAML)

	_, err := f.Query(context.Background(), operatorPrincipal("acme"), meetingsQuery())
	wantCode(t, err, core.PERMISSION_DENIED)
	if le.count != 0 || as.count != 0 {
		t.Fatal("denied query must emit NO provenance")
	}
}

func TestFederator_MissingLegDepsFailsClosed(t *testing.T) {
	f, _, _, deps := newTestFederator(t)
	delete(deps, "gcalendar")
	_, err := f.Query(context.Background(), operatorPrincipal("acme"), meetingsQuery())
	wantCode(t, err, core.SOURCE_UNAVAILABLE)
}

func TestFederator_CatalogPort(t *testing.T) {
	f, _, _, _ := newTestFederator(t)
	us, err := f.Catalog(context.Background(), operatorPrincipal("acme"))
	if err != nil {
		t.Fatal(err)
	}
	if len(us.Sources) != 2 {
		t.Fatalf("want both sources in the unified schema, got %+v", us.Sources)
	}
}

func TestFederator_PlanErrorPropagates(t *testing.T) {
	f, _, _, _ := newTestFederator(t)
	q := meetingsQuery()
	q.Targets[0].Source = "nope"
	_, err := f.Query(context.Background(), operatorPrincipal("acme"), q)
	wantCode(t, err, core.SCHEMA_NOT_FOUND)
}

func TestFederator_MergedBoundFailsClosed(t *testing.T) {
	f, _, _, _ := newTestFederator(t)
	q := meetingsQuery()
	q.Links = nil
	q.Limit = 1
	_, err := f.Query(context.Background(), operatorPrincipal("acme"), q)
	wantCode(t, err, core.RESULT_TOO_LARGE)
}

func TestFederator_ProvenanceUnwiredFailsClosed(t *testing.T) {
	f, _, _, _ := newTestFederator(t)
	f.prov = Provenance{}
	_, err := f.Query(context.Background(), operatorPrincipal("acme"), meetingsQuery())
	wantCode(t, err, core.INTERNAL_ERROR)
}

func TestFederator_UnwiredFailsClosed(t *testing.T) {
	var nilF *Federator
	if _, err := nilF.Query(context.Background(), operatorPrincipal("acme"), meetingsQuery()); err == nil {
		t.Fatal("nil federator must fail closed")
	}
	if _, err := nilF.Catalog(context.Background(), operatorPrincipal("acme")); err == nil {
		t.Fatal("nil federator catalog must fail closed")
	}
	f := NewFederator(NewPlanner(newTestCatalog(t), DefaultBounds()), Governors{}, Provenance{}, nil, nil, DefaultBounds())
	if _, err := f.Query(context.Background(), operatorPrincipal("acme"), meetingsQuery()); err == nil {
		t.Fatal("nil deps must fail closed")
	}
	if _, err := f.Catalog(context.Background(), operatorPrincipal("acme")); err == nil {
		t.Fatal("nil catalog must fail closed")
	}
}
