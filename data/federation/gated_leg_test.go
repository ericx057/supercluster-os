package federation

import (
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/rest"
	"github.com/ericx057/supercluster-dataplane/data/residency"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type bodyDriver struct{ body string }

func (d bodyDriver) Do(_ context.Context, req *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(d.body)), Request: req}, nil
}

type nopObserver struct{}

func (nopObserver) RecordOp(context.Context, base.OpInfo)                         {}
func (nopObserver) Log(context.Context, base.LogLevel, string, map[string]string) {}
func (nopObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

type nopSandbox struct{}

func (nopSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

const tenantRedactedYAML = `
schema_version: 1
agents:
  reader:
    sources:
      crm:
        operations:
          - verb: read
            tables: [contacts]
            row_filter: "row['tenant_id'] == caller.tenant_id"
            redact_response: [tenant_id]
`

func runGatedRestLeg(t *testing.T, yaml, body string, limit int, projection ...string) (legRows, error) {
	t.Helper()
	gate, svc := buildGate(t, yaml)
	ad, err := rest.New(rest.WithDriver(bodyDriver{body: body}), rest.WithObserver(nopObserver{}), rest.WithSandbox(nopSandbox{}),
		rest.WithPolicyGate(gate), rest.WithPolicyService(svc), rest.WithPolicyCaller(readerCaller()), rest.WithPolicySource("crm"))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := ad.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "crm", AdapterID: "rest",
		Options: map[string]string{"base_url": "https://api.example.test/v1", "allowed_hosts": "api.example.test", "auth": "bearer", "auth_token": "tk"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ad.Close(conn) })
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := LegDeps{Adapter: ad, Conn: conn, Region: residency.Region("us-east-1"), Op: readOpFor("crm"), Caller: readerCaller(),
		Meta: result.PolicyMeta{Tenant: "acme", PolicyVersion: 1}}
	leg := testLeg()
	leg.Query.Limit = limit
	leg.Query.Projection = projection
	return executeLeg(context.Background(), g, testPrincipal, leg, d, 100)
}

const tenantRows = `{"id":1,"tenant_id":"acme"}
{"id":2,"tenant_id":"globex"}
{"id":3,"tenant_id":"acme"}
{"id":4,"tenant_id":"globex"}
`

func TestExecuteLeg_GatedAdapterRowFilterOnRedactedColumn(t *testing.T) {
	for name, proj := range map[string][]string{"projected": {"id"}, "select_all": nil} {
		t.Run(name, func(t *testing.T) {
			lr, err := runGatedRestLeg(t, tenantRedactedYAML, tenantRows, 100, proj...)
			if err != nil {
				t.Fatalf("executeLeg: %v", err)
			}
			if got := ids(t, lr.Rows); !slices.Equal(got, []int64{1, 3}) {
				t.Fatalf("ids = %v, want [1 3]", got)
			}
			if findField(lr.Rows, "tenant_id") {
				t.Fatal("redacted tenant_id leaked to the caller")
			}
		})
	}
}

func TestGatedRestStream_UnauthorizedReadStillDropsFilterColumn(t *testing.T) {
	gate, svc := buildGate(t, tenantRedactedYAML)
	ad, err := rest.New(rest.WithDriver(bodyDriver{body: tenantRows}), rest.WithObserver(nopObserver{}), rest.WithSandbox(nopSandbox{}),
		rest.WithPolicyGate(gate), rest.WithPolicyService(svc), rest.WithPolicyCaller(readerCaller()), rest.WithPolicySource("crm"))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := ad.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "crm", AdapterID: "rest",
		Options: map[string]string{"base_url": "https://api.example.test/v1", "allowed_hosts": "api.example.test", "auth": "bearer", "auth_token": "tk"}})
	if err != nil {
		t.Fatal(err)
	}
	defer ad.Close(conn)
	s, err := ad.Stream(context.Background(), conn, core.Query{Target: "contacts"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rr := s.(core.RowReader)
	n := 0
	for s.Next(context.Background()) {
		n++
		if slices.Contains(rr.Columns(), "tenant_id") {
			t.Fatalf("tenant_id returned on an unauthorized read: %v", rr.Columns())
		}
	}
	if s.Err() != nil || n != 2 {
		t.Fatalf("rows = %d err = %v, want 2 acme rows", n, s.Err())
	}
}

func TestExecuteLeg_GatedAdapterFilteredPageCountsAsDrained(t *testing.T) {
	lr, err := runGatedRestLeg(t, tenantRedactedYAML, tenantRows, 4, "id")
	if err != nil {
		t.Fatalf("executeLeg: %v", err)
	}
	if len(lr.Rows) != 2 || lr.Drained != 4 {
		t.Fatalf("rows = %d drained = %d, want 2 rows from a 4-row backend page", len(lr.Rows), lr.Drained)
	}
	pl := Plan{Legs: []Leg{{Query: core.Query{Limit: 4}}}}
	if !legsTruncated(pl, []legRows{lr}) {
		t.Fatal("a backend page that hit its limit must report truncated")
	}
	if c := legCost([]legRows{{Drained: 2 * rowsPerCostUnit, Yielded: 1}}); c != 1 {
		t.Fatalf("legCost = %d, want 1 (billed on rows the adapter yielded)", c)
	}
}

func TestDropAfterRowFilter_DottedFieldIsNeverWithheld(t *testing.T) {
	meta := result.PolicyMeta{
		Rules:     []result.RedactionRule{{Column: "meta.class", Action: result.ActionDrop}, {Column: "TENANT_ID", Action: result.ActionDrop}},
		RowFilter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{eqFilter("meta.class", core.NewStringFilterValue("x")).Root, eqFilter("tenant_id", core.NewStringFilterValue("acme")).Root}}},
	}
	out, hidden, withheld := dropAfterRowFilter(meta, nil, nil)
	if !slices.Equal(withheld, []string{"tenant_id"}) || !slices.Equal(hidden, []string{"tenant_id"}) {
		t.Fatalf("hidden = %v withheld = %v, want only tenant_id", hidden, withheld)
	}
	if len(out.Rules) != 1 || out.Rules[0].Column != "meta.class" {
		t.Fatalf("rules = %v, want the dotted drop rule kept", out.Rules)
	}
}

func TestExecuteLeg_MandatedFilterFieldAbsentRefuses(t *testing.T) {
	ad := &projectingAdapter{}
	gate, svc := buildGate(t, rowFilterPolicy("row['region'] == 'eu'"))
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := testDeps(&ad.countingAdapter)
	d.Adapter = ad
	d.Op = readOpFor("crm")
	d.Meta = result.PolicyMeta{Tenant: "acme", PolicyVersion: 1}
	_, err := executeLeg(context.Background(), g, testPrincipal, testLeg(), d, 100)
	wantCode(t, err, core.FEATURE_DISABLED)
}
