package federation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
	"github.com/ericx057/supercluster-dataplane/data/registry"
	"github.com/ericx057/supercluster-dataplane/data/residency"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

const aggYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: aggregate
            tables: [contacts]
`

const readExcludesSalaryYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            columns:
              exclude: [salary]
          - verb: aggregate
            tables: [contacts]
`

const aggTenantFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: aggregate
            tables: [contacts]
            row_filter: "row['tenant'] == 'acme'"
`

func aggQuery(spec AggregateSpec) FederatedQuery {
	return FederatedQuery{Targets: []Target{{Source: "crm", Object: "contacts"}}, Aggregate: &spec}
}

func avgSalaryByDept() AggregateSpec {
	return AggregateSpec{GroupBy: []string{"dept"}, Metrics: []Metric{{Op: OpAvg, Column: "salary"}}}
}

var aggCols = []string{"dept", "salary", "email", "tenant"}

func contactRows(nEng, nOps int) [][]any {
	var out [][]any
	for i := range nEng {
		out = append(out, []any{"eng", int64(100 + i), fmt.Sprintf("e%d@x.io", i), "acme"})
	}
	for i := range nOps {
		out = append(out, []any{"ops", int64(50 + i), fmt.Sprintf("o%d@x.io", i), "acme"})
	}
	return out
}

func aggCatalog(t *testing.T) *catalog.UnifiedCatalog {
	t.Helper()
	reg := registry.NewInMemoryConnectorCatalog()
	if err := reg.Upsert("acme", registry.ConnectorEntry{SourceID: "crm", AuthState: registry.AuthStateOK}); err != nil {
		t.Fatal(err)
	}
	cols := make([]core.SchemaColumn, len(aggCols))
	for i, c := range aggCols {
		cols[i] = core.SchemaColumn{Name: c}
	}
	src := &planStubSchemas{schemas: map[string]core.Schema{
		"crm": {SourceID: "crm", Objects: []core.SchemaObject{{Name: "contacts", Kind: "table", Columns: cols}}},
	}}
	return catalog.NewUnifiedCatalog(reg, src, catalog.NewInMemoryEntityLinks())
}

func newAggFederator(t *testing.T, yaml string, rows [][]any, b Bounds, opts ...Option) (*Federator, *stubAdapter, *fakeAudit) {
	t.Helper()
	gate, svc := buildGate(t, yaml)
	cat := aggCatalog(t)
	ad := &stubAdapter{cols: aggCols, rows: rows}
	deps := mapDeps{"crm": {
		Adapter: ad, Conn: fakeConn{}, Region: residency.Region("us-east-1"),
		Op: readOpFor("crm"), Caller: readerCaller(), Meta: testMeta(),
	}}
	as := &fakeAudit{}
	f := NewFederator(NewPlanner(cat, b),
		Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: &fakeLineage{}, Audit: as}, deps, cat, b, opts...)
	return f, ad, as
}

func aggLeg(spec AggregateSpec) Leg {
	leg := testLeg()
	leg.Query.Projection = spec.Columns()
	leg.Query.Limit = DefaultBounds().MaxRowsPerLeg
	leg.Agg = &spec
	return leg
}

func TestPlan_AggregateSingleTargetOnly(t *testing.T) {
	p := NewPlanner(aggCatalog(t), DefaultBounds())
	ctx, all := context.Background(), agent.Scope{All: true}
	spec := avgSalaryByDept()

	two := aggQuery(spec)
	two.Targets = append(two.Targets, Target{Source: "crm", Object: "contacts"})
	linked := aggQuery(spec)
	linked.Links = []LinkRef{{Name: "customer"}}
	resolved := aggQuery(spec)
	resolved.ResolvedLinks = []catalog.EntityLink{{Name: "x", LeftSource: "crm", RightSource: "crm"}}
	fields := aggQuery(spec)
	fields.Targets[0].Fields = []string{"dept"}
	bad := aggQuery(AggregateSpec{})
	for name, q := range map[string]FederatedQuery{"two targets": two, "links": linked, "resolved links": resolved, "fields": fields, "invalid spec": bad} {
		_, err := p.Plan(ctx, "acme", all, q)
		if err == nil {
			t.Fatalf("%s: aggregate plan accepted", name)
		}
		wantCode(t, err, core.INVALID_QUERY)
	}

	q := aggQuery(spec)
	q.Limit = 3
	pl, err := p.Plan(ctx, "acme", all, q)
	if err != nil {
		t.Fatal(err)
	}
	leg := pl.Legs[0]
	if !slices.Equal(leg.Query.Projection, spec.Columns()) {
		t.Fatalf("Projection = %v, want %v", leg.Query.Projection, spec.Columns())
	}
	if leg.Query.Limit != DefaultBounds().MaxRowsPerLeg {
		t.Fatalf("Limit = %d, want the per-leg ceiling", leg.Query.Limit)
	}
	if leg.Agg == nil || pl.Aggregate == nil {
		t.Fatal("aggregate spec not carried on the plan")
	}
	if q.Targets[0].Fields != nil {
		t.Fatal("Plan mutated the caller's target fields")
	}

	pl, err = p.Plan(ctx, "acme", all, aggQuery(AggregateSpec{Metrics: []Metric{{Op: OpCount}}}))
	if err != nil {
		t.Fatal(err)
	}
	if len(pl.Legs[0].Query.Projection) != 0 {
		t.Fatalf("count(*) projection = %v, want the default", pl.Legs[0].Query.Projection)
	}
}

func recordedAggOp(t *testing.T, spec AggregateSpec) policy.Operation {
	t.Helper()
	rec := &decisionRecorder{}
	gate, svc := buildAuditedGate(t, aggYAML, rec)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	if _, err := executeLeg(context.Background(), g, testPrincipal, aggLeg(spec), testDeps(&countingAdapter{}), 100); err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	evs := rec.events()
	if len(evs) != 1 {
		t.Fatalf("decisions = %d, want 1", len(evs))
	}
	return evs[0].Op
}

func TestExecuteLeg_AggregateUsesAggregateVerbAndShape(t *testing.T) {
	op := recordedAggOp(t, avgSalaryByDept())
	if op.Verb != policy.VerbAggregate {
		t.Fatalf("Verb = %q, want aggregate", op.Verb)
	}
	a := op.Aggregate
	if a == nil || !slices.Equal(a.GroupBy, []string{"dept"}) || !slices.Equal(a.Funcs, []string{"avg(salary)"}) || a.MinGroupEstimate != -1 {
		t.Fatalf("Aggregate = %+v", a)
	}
	if !slices.Equal(op.Columns, []string{"dept", "salary"}) {
		t.Fatalf("Columns = %v", op.Columns)
	}
}

func TestExecuteLeg_AggregateNeverClaimsAnEstimate(t *testing.T) {
	specs := []AggregateSpec{
		avgSalaryByDept(),
		{Metrics: []Metric{{Op: OpCount}}},
		{GroupBy: []string{"tenant", "dept"}, Metrics: []Metric{{Op: OpMax, Column: "salary"}, {Op: OpCount}}, Top: 3},
	}
	for _, s := range specs {
		if op := recordedAggOp(t, s); op.Aggregate == nil || op.Aggregate.MinGroupEstimate != -1 {
			t.Fatalf("spec %+v: Aggregate = %+v, want MinGroupEstimate -1", s, op.Aggregate)
		}
	}
}

func TestExecuteLeg_ReadRuleDoesNotAllowAggregate(t *testing.T) {
	ad := &countingAdapter{}
	gate, svc := buildGate(t, allowYAML)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	_, err := executeLeg(context.Background(), g, testPrincipal, aggLeg(avgSalaryByDept()), testDeps(ad), 100)
	wantCode(t, err, core.PERMISSION_DENIED)
	if ad.streamCalls.Load() != 0 {
		t.Fatalf("streamCalls = %d, want 0", ad.streamCalls.Load())
	}
}

func TestExecuteLeg_AggregateMaskedColumnRefusedBeforeDrain(t *testing.T) {
	gate, svc := buildGate(t, aggYAML)
	src := &stubRedactions{rules: []result.RedactionRule{{Column: "phone", Action: result.ActionMask}}}
	run := func(spec AggregateSpec) (error, int32) {
		ad := &countingAdapter{}
		g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t), Redactions: src}
		_, err := executeLeg(context.Background(), g, testPrincipal, aggLeg(spec), testDeps(ad), 100)
		return err, ad.streamCalls.Load()
	}
	refused := map[string]AggregateSpec{
		"email": {Metrics: []Metric{{Op: OpSum, Column: "email"}}},
		"phone": {GroupBy: []string{"phone"}, Metrics: []Metric{{Op: OpCount}}},
	}
	refused2 := []AggregateSpec{
		{Metrics: []Metric{{Op: OpAvg, Column: "email"}}},
		{Metrics: []Metric{{Op: OpMin, Column: "email"}}},
		{Metrics: []Metric{{Op: OpMax, Column: "email"}}},
		{Metrics: []Metric{{Op: OpCount, Column: "phone"}}},
		{Metrics: []Metric{{Op: OpCountDistinct, Column: "phone"}}},
	}
	for col, spec := range refused {
		err, calls := run(spec)
		wantMessage(t, err, core.INVALID_QUERY, "aggregate_redacted_column:"+col)
		if calls != 0 {
			t.Fatalf("%+v: streamCalls = %d, want 0", spec, calls)
		}
	}
	for _, spec := range refused2 {
		err, calls := run(spec)
		var ce *core.Error
		if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY || !strings.HasPrefix(ce.Message, "aggregate_redacted_column:") || calls != 0 {
			t.Fatalf("%+v: err = %v, streamCalls = %d", spec, err, calls)
		}
	}
	allowed := []AggregateSpec{
		{Metrics: []Metric{{Op: OpCountDistinct, Column: "email"}}},
		{GroupBy: []string{"email"}, Metrics: []Metric{{Op: OpCount}}},
		{Metrics: []Metric{{Op: OpCount}}},
	}
	for _, spec := range allowed {
		if err, calls := run(spec); err != nil || calls != 1 {
			t.Fatalf("%+v: err = %v, streamCalls = %d, want a drain", spec, err, calls)
		}
	}
}

func TestCheckAggregateRedactions_CaseInsensitive(t *testing.T) {
	rules := []result.RedactionRule{{Column: "Email", Action: result.ActionHash}, {Column: "note", Action: result.ActionNone}}
	if err := checkAggregateRedactions(rules, AggregateSpec{Metrics: []Metric{{Op: OpSum, Column: "email"}}}); err == nil {
		t.Fatal("hashed column matched case-sensitively")
	}
	if err := checkAggregateRedactions(rules, AggregateSpec{GroupBy: []string{"note"}, Metrics: []Metric{{Op: OpSum, Column: "note"}}}); err != nil {
		t.Fatalf("ActionNone refused: %v", err)
	}
}

func TestFederator_AggregateEndToEnd(t *testing.T) {
	f, _, as := newAggFederator(t, aggYAML, contactRows(6, 2), DefaultBounds())
	spec := avgSalaryByDept()
	res, err := f.Query(context.Background(), operatorPrincipal("acme"), aggQuery(spec))
	if err != nil {
		t.Fatal(err)
	}
	a := res.Aggregate
	if a == nil || len(a.Groups) != 1 || a.Groups[0].Keys[0].Text != "eng" {
		t.Fatalf("Aggregate = %+v, want eng only", a)
	}
	if a.Suppressed != 1 || !a.Complete || res.Records != nil {
		t.Fatalf("Suppressed = %d Complete = %v Records = %v", a.Suppressed, a.Complete, res.Records)
	}
	if res.ContentSHA != a.contentSHA(spec) {
		t.Fatal("ContentSHA is not the aggregate's content hash")
	}
	payload := string(as.last.Payload)
	for _, want := range []string{"verb=aggregate", "agg=groupby=dept;metrics=avg(salary);order=;top=0", "input_sha=", "suppressed=1", "complete=true", "channel="} {
		if !strings.Contains(payload, want) {
			t.Fatalf("audit payload %q lacks %q", payload, want)
		}
	}
}

func TestCanonAggregateSpec(t *testing.T) {
	got := canonAggregateSpec(AggregateSpec{
		GroupBy: []string{"dept"}, Metrics: []Metric{{Op: OpCount}, {Op: OpAvg, Column: "salary"}},
		OrderBy: &OrderBy{Key: "avg(salary)", Desc: true}, Top: 10,
	})
	if want := "groupby=dept;metrics=avg(salary),count(*);order=avg(salary):desc;top=10"; got != want {
		t.Fatalf("canon = %q, want %q", got, want)
	}
}

func TestFederator_AggregateCompleteFalseAtCeiling(t *testing.T) {
	b := Bounds{MaxSources: 8, MaxRowsPerLeg: 4, MaxJoinedRows: 100000}
	f, _, _ := newAggFederator(t, aggYAML, contactRows(4, 0), b)
	res, err := f.Query(context.Background(), operatorPrincipal("acme"), aggQuery(AggregateSpec{Metrics: []Metric{{Op: OpCount}}}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Aggregate.Complete || !res.Truncated {
		t.Fatalf("Complete = %v Truncated = %v, want a partial aggregate", res.Aggregate.Complete, res.Truncated)
	}
}

func TestFederator_AggregateRoleK(t *testing.T) {
	f, _, _ := newAggFederator(t, aggYAML+"    aggregation: {min_group_size: 2}\n", contactRows(6, 2), DefaultBounds())
	res, err := f.Query(context.Background(), operatorPrincipal("acme"), aggQuery(avgSalaryByDept()))
	if err != nil {
		t.Fatal(err)
	}
	a := res.Aggregate
	if len(a.Groups) != 2 || a.Suppressed != 0 || a.MinGroupSize != 2 {
		t.Fatalf("Aggregate = %+v, want both groups at k=2", a)
	}
}

func TestFederator_AggregateAppliesTenantRowFilter(t *testing.T) {
	rows := contactRows(5, 0)
	for i := range 5 {
		rows = append(rows, []any{"eng", int64(9000 + i), "z@x.io", "globex"})
	}
	f, _, _ := newAggFederator(t, aggTenantFilterYAML, rows, DefaultBounds())
	res, err := f.Query(context.Background(), operatorPrincipal("acme"), aggQuery(AggregateSpec{
		GroupBy: []string{"dept"}, Metrics: []Metric{{Op: OpCount}, {Op: OpMax, Column: "salary"}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	g := res.Aggregate.Groups
	if len(g) != 1 || g[0].Metrics[0].Text != "5" || g[0].Metrics[1].Text != "104" {
		t.Fatalf("groups = %+v, want only acme's 5 rows", g)
	}
}

func TestFederator_RawReadKeepsReadOpAndStripsExcluded(t *testing.T) {
	f, ad, as := newAggFederator(t, readExcludesSalaryYAML, contactRows(6, 0), DefaultBounds())
	ctx, op := context.Background(), policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: "contacts"}
	innerVerb := func() policy.Verb {
		return policy.EffectiveInnerOp(ad.lastCtx.Load().(ctxBox).ctx, readerCaller(), op).Verb
	}

	res, err := f.Query(ctx, operatorPrincipal("acme"), FederatedQuery{Targets: []Target{{Source: "crm", Object: "contacts"}}})
	if err != nil {
		t.Fatal(err)
	}
	if v := innerVerb(); v != policy.VerbRead {
		t.Fatalf("raw read authorized the inner gate as %q", v)
	}
	if res.Aggregate != nil || len(res.Records) != 6 {
		t.Fatalf("raw read result = %+v", res)
	}
	for _, r := range res.Records {
		if _, ok := r.Fields["salary"]; ok {
			t.Fatalf("raw read returned an excluded column: %v", r.Fields)
		}
	}
	if p := string(as.last.Payload); strings.Contains(p, "verb=") || strings.Contains(p, "agg=") {
		t.Fatalf("raw read audit payload changed: %q", p)
	}

	agg, err := f.Query(ctx, operatorPrincipal("acme"), aggQuery(avgSalaryByDept()))
	if err != nil {
		t.Fatal(err)
	}
	if v := innerVerb(); v != policy.VerbAggregate {
		t.Fatalf("aggregate leg authorized the inner gate as %q", v)
	}
	if m := agg.Aggregate.Groups[0].Metrics[0]; m.Kind == AggNull {
		t.Fatalf("avg(salary) = %+v, want a value", m)
	}
}

func TestExecuteLeg_RawReadOperationHasNoAggregate(t *testing.T) {
	rec := &decisionRecorder{}
	gate, svc := buildAuditedGate(t, allowYAML, rec)
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	lr, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), testDeps(&countingAdapter{}), 100)
	if err != nil {
		t.Fatal(err)
	}
	if op := rec.events()[0].Op; op.Verb != policy.VerbRead || op.Aggregate != nil {
		t.Fatalf("raw read op = %+v", op)
	}
	if lr.MinGroupSize != 0 {
		t.Fatalf("raw read resolved k = %d", lr.MinGroupSize)
	}
}

func TestQueryKey_AggregateSpecSeparatesEntries(t *testing.T) {
	f, p, q := keyFixture(t)
	key := func(spec *AggregateSpec) string {
		qq := q
		qq.Aggregate = spec
		k, err := f.queryKey(context.Background(), p, qq, "")
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	avg := avgSalaryByDept()
	maxSpec := AggregateSpec{GroupBy: []string{"dept"}, Metrics: []Metric{{Op: OpMax, Column: "salary"}}}
	kAvg, kMax, kNone := key(&avg), key(&maxSpec), key(nil)
	if kAvg == kMax || kAvg == kNone || kMax == kNone {
		t.Fatal("aggregate specs share a cache entry")
	}
	if kNone != ordinaryReadKey {
		t.Fatalf("the ordinary read key moved: %s", kNone)
	}
}

func TestFederator_AggregateCacheHitStillAudited(t *testing.T) {
	now := time.Now()
	c, err := cache.New(64, 30*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	f, ad, as := newAggFederator(t, aggYAML, contactRows(6, 2), DefaultBounds(), WithCache(c))
	for range 2 {
		res, err := f.Query(context.Background(), operatorPrincipal("acme"), aggQuery(avgSalaryByDept()))
		if err != nil {
			t.Fatal(err)
		}
		if g := res.Aggregate.Groups[0]; g.Keys[0].Text != "eng" {
			t.Fatalf("cached group = %+v", g)
		}
		res.Aggregate.Groups[0].Keys[0].Text = "x"
	}
	if ad.streamCalls.Load() != 1 {
		t.Fatalf("streamCalls = %d, want 1", ad.streamCalls.Load())
	}
	if as.count != 2 || as.last.Topic != audit.TopicDataResult {
		t.Fatalf("audit count = %d topic = %q, want 2 data results", as.count, as.last.Topic)
	}
}

func TestFederator_AggregateCostScalesWithRows(t *testing.T) {
	now := time.Now()
	adm, err := admission.NewController(admission.Limits{
		DefaultAgentRPM: 1000, DefaultAgentCost: 3, SwarmRPM: 1000, DefaultBackendRPM: 1000, CostTTL: time.Hour, ReplicaShare: 1,
	}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	f, _, _ := newAggFederator(t, aggYAML, contactRows(10_000, 0), DefaultBounds(), WithAdmission(adm))
	p := agentPrincipal("agent-1", "crm")
	if _, err := f.Query(context.Background(), p, aggQuery(AggregateSpec{Metrics: []Metric{{Op: OpCount}}})); err != nil {
		t.Fatal(err)
	}
	wantCode(t, adm.AdmitAgent(p), core.RATE_LIMITED)
}

func TestFederator_RowReadCostScalesWithRows(t *testing.T) {
	now := time.Now()
	adm, err := admission.NewController(admission.Limits{
		DefaultAgentRPM: 1000, DefaultAgentCost: 3, SwarmRPM: 1000, DefaultBackendRPM: 1000, CostTTL: time.Hour, ReplicaShare: 1,
	}, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	f, _, _ := newAggFederator(t, readExcludesSalaryYAML, contactRows(10_000, 0), DefaultBounds(), WithAdmission(adm))
	p := agentPrincipal("agent-1", "crm")
	q := FederatedQuery{Targets: []Target{{Source: "crm", Object: "contacts", Fields: []string{"dept"}}}}
	if _, err := f.Query(context.Background(), p, q); err != nil {
		t.Fatal(err)
	}
	wantCode(t, adm.AdmitAgent(p), core.RATE_LIMITED)
}

func TestIssue_RefusesAggregate(t *testing.T) {
	f, ad, _ := newAggFederator(t, aggYAML, contactRows(6, 0), DefaultBounds())
	_, err := f.Issue(context.Background(), agentPrincipal("agent-1", "crm"), aggQuery(avgSalaryByDept()))
	wantMessage(t, err, core.INVALID_QUERY, "parcel_aggregate_unsupported")
	if ad.streamCalls.Load() != 0 {
		t.Fatal("a refused aggregate parcel touched the backend")
	}
}

func TestQuery_FlooredAggregateRefused(t *testing.T) {
	fx := floorFixture(t, core.SensitivityRestricted, queryFloorBounds())
	q := aboveFloorQuery()
	q.Targets[0].Fields = nil
	q.Aggregate = &AggregateSpec{GroupBy: []string{"name"}, Metrics: []Metric{{Op: OpCount}}}
	res, err := fx.f.Query(context.Background(), agentPrincipal("agent-1", "crm"), q)
	wantMessage(t, err, core.PERMISSION_DENIED, "federation: this read requires the governed parcel workflow")
	if res.ParcelWire != "" {
		t.Fatal("a floored aggregate minted a parcel")
	}
}
