package federation

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func keyFixture(t *testing.T) (*Federator, agent.Principal, FederatedQuery) {
	t.Helper()
	f, _ := newTwoSourceFederator(t)
	p := agent.Principal{Tenant: "acme", AgentID: "a1", Scope: agent.Scope{Sources: []string{"zendesk", "payroll"}}}
	q := FederatedQuery{Targets: []Target{
		{Source: "zendesk", Object: "tickets", Fields: []string{"b", "a"}},
		{Source: "payroll", Object: "salaries"},
	}, Limit: 10}
	return f, p, q
}

func TestQueryKey_DeterministicAndOrderInsensitive(t *testing.T) {
	f, p, q := keyFixture(t)
	k1, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	q2 := FederatedQuery{Targets: []Target{q.Targets[1], {Source: "zendesk", Object: "tickets", Fields: []string{"a", "b"}}}, Limit: 10}
	k2, err := f.queryKey(context.Background(), p, q2, "")
	if err != nil {
		t.Fatal(err)
	}
	if k1 != k2 {
		t.Fatalf("normalization broken: %s != %s", k1, k2)
	}
}

func TestPolicyEpoch_UnwiredAndDedup(t *testing.T) {
	if policyEpoch(nil, "acme") != "unwired" {
		t.Fatal("nil policy service must fingerprint as unwired")
	}
	f, p, _ := keyFixture(t)
	dup := FederatedQuery{Targets: []Target{
		{Source: "zendesk", Object: "tickets"},
		{Source: "zendesk", Object: "comments"},
	}, Limit: 5}
	if _, err := f.queryKey(context.Background(), p, dup, ""); err != nil {
		t.Fatalf("duplicate-source query must key: %v", err)
	}
}

func TestQueryKey_IsolationDimensions(t *testing.T) {
	f, p, q := keyFixture(t)
	base, _ := f.queryKey(context.Background(), p, q, "")

	pTenantB := p
	pTenantB.Tenant = "globex"
	pScoped := p
	pScoped.Scope = agent.Scope{Sources: []string{"zendesk", "payroll", "crm"}}
	qLimit := q
	qLimit.Limit = 11

	for name, variant := range map[string]func() (string, error){
		"tenant": func() (string, error) { return f.queryKey(context.Background(), pTenantB, q, "") },
		"scope":  func() (string, error) { return f.queryKey(context.Background(), pScoped, q, "") },
		"limit":  func() (string, error) { return f.queryKey(context.Background(), p, qLimit, "") },
		"policy epoch": func() (string, error) {
			f.epochFn = func(string) string { return "epoch-2" }
			return f.queryKey(context.Background(), p, q, "")
		},
	} {
		k, err := variant()
		if err != nil {
			if name == "tenant" {
				continue
			}
			t.Fatalf("%s: %v", name, err)
		}
		if k == base {
			t.Fatalf("%s must change the key", name)
		}
	}
}

func TestQueryKey_ResidencyEpochChangesTheKey(t *testing.T) {
	f, p, q := keyFixture(t)
	src := newFakeResidencyEpoch("console|us-east-1,eu-west-1")
	f.gov.Residency = src

	wide, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	if again != wide {
		t.Fatal("an unchanged residency policy must produce the same key, or the cache never hits")
	}

	src.set("console|eu-west-1")
	narrow, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	if narrow == wide {
		t.Fatal("a narrowed residency policy produced the SAME key, so every entry cached under the wider set is still servable")
	}
}

func TestQueryKey_ReaderNarrowsTheEntry(t *testing.T) {
	f, p, q := keyFixture(t)
	shared, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	scoped, err := f.queryKey(context.Background(), p, q, "a1")
	if err != nil {
		t.Fatal(err)
	}
	if scoped == shared {
		t.Fatal("a reader-scoped key must differ from the shared one")
	}
	other, err := f.queryKey(context.Background(), p, q, "a2")
	if err != nil {
		t.Fatal(err)
	}
	if other == scoped {
		t.Fatal("two readers must not share a reader-scoped entry")
	}
	again, err := f.queryKey(context.Background(), p, q, "a1")
	if err != nil {
		t.Fatal(err)
	}
	if again != scoped {
		t.Fatal("reader-scoped keys must stay deterministic")
	}
}

func TestQueryKey_PredicateValueBearing(t *testing.T) {
	f, p, _ := keyFixture(t)
	mk := func(id string) FederatedQuery {
		return FederatedQuery{Targets: []Target{
			{Source: "zendesk", Object: "tickets", Predicates: eq("id", id)},
		}, Limit: 50}
	}
	k1, err := f.queryKey(context.Background(), p, mk("tik-1"), "")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := f.queryKey(context.Background(), p, mk("tik-2"), "")
	if err != nil {
		t.Fatal(err)
	}
	if k1 == k2 {
		t.Fatalf("queries differing only in predicate value share key %s — cache serves wrong rows", k1)
	}
	k1b, _ := f.queryKey(context.Background(), p, mk("tik-1"), "")
	if k1 != k1b {
		t.Fatalf("determinism broken: %s != %s", k1, k1b)
	}
}

func TestQueryKey_JoinedAndUnjoinedReplaysDoNotShareAnEntry(t *testing.T) {
	f, p, q := keyFixture(t)
	unjoined, err := f.queryKey(context.Background(), p, q, "a1")
	if err != nil {
		t.Fatal(err)
	}
	joined := q
	joined.ResolvedLinks = []catalog.EntityLink{{
		Name: "customer", LeftSource: "zendesk", LeftField: "cust_id",
		RightSource: "payroll", RightField: "cust_id",
	}}
	jk, err := f.queryKey(context.Background(), p, joined, "a1")
	if err != nil {
		t.Fatal(err)
	}
	if jk == unjoined {
		t.Fatalf("a joined replay shares the unjoined replay's entry (%s): the cache serves the union's rows for the join's key", jk)
	}
}

func TestQueryKey_ResolvedLinkFoldsSidesNotName(t *testing.T) {
	f, p, q := keyFixture(t)
	mk := func(l catalog.EntityLink) string {
		t.Helper()
		v := q
		v.ResolvedLinks = []catalog.EntityLink{l}
		k, err := f.queryKey(context.Background(), p, v, "a1")
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	base := catalog.EntityLink{
		Name: "customer", LeftSource: "zendesk", LeftField: "cust_id",
		RightSource: "payroll", RightField: "cust_id",
	}
	renamed := base
	renamed.Name = "a-totally-different-name"
	if mk(base) != mk(renamed) {
		t.Fatal("two identically-sided links produce identical rows and must share an entry — the Name is in the key")
	}
	for _, tt := range []struct {
		name   string
		mutate func(*catalog.EntityLink)
	}{
		{"right field", func(l *catalog.EntityLink) { l.RightField = "employee_id" }},
		{"left field", func(l *catalog.EntityLink) { l.LeftField = "account_id" }},
		{"left source", func(l *catalog.EntityLink) { l.LeftSource = "salesforce" }},
		{"right source", func(l *catalog.EntityLink) { l.RightSource = "workday" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rekeyed := base
			tt.mutate(&rekeyed)
			if mk(base) == mk(rekeyed) {
				t.Fatalf("two links differing in %s join different rows and must not share an entry", tt.name)
			}
		})
	}
}

const ordinaryReadKey = "f0ec70e900021de0a10908b949bc9f47974fd3d23b3d345767b622df8e39f28d"

func TestQueryKey_OrdinaryReadKeyIsUnchanged(t *testing.T) {
	f, p, q := keyFixture(t)
	if len(q.Links) != 0 || len(q.ResolvedLinks) != 0 {
		t.Fatalf("fixture assumption broken: the ordinary read must carry no links at all, got %+v / %+v", q.Links, q.ResolvedLinks)
	}
	k, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	if k != ordinaryReadKey {
		t.Fatalf("the ordinary read key MOVED: got %s, want %s — every deployed cache entry just became a miss", k, ordinaryReadKey)
	}
}

func TestQueryKey_RolesPartitionTheCache(t *testing.T) {
	f, p, q := keyFixture(t)
	f.roles = staticRoles{"a1": "analyst", "a2": "auditor"}

	a := p
	b := p
	b.AgentID = "a2"

	ka, err := f.queryKey(context.Background(), a, q, "")
	if err != nil {
		t.Fatal(err)
	}
	kb, err := f.queryKey(context.Background(), b, q, "")
	if err != nil {
		t.Fatal(err)
	}
	if ka == kb {
		t.Fatal("two agents governed by different policy roles share a cache entry")
	}
}

func TestQueryKey_SameRoleStillShares(t *testing.T) {
	f, p, q := keyFixture(t)
	f.roles = staticRoles{"a1": "analyst", "a2": "analyst"}

	b := p
	b.AgentID = "a2"

	ka, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	kb, err := f.queryKey(context.Background(), b, q, "")
	if err != nil {
		t.Fatal(err)
	}
	if ka != kb {
		t.Fatal("two agents under one role stopped sharing entries; the cache is now per-agent")
	}
}

func TestQueryKey_NoRoleResolverLeavesTheKeyUnchanged(t *testing.T) {
	f, p, q := keyFixture(t)
	if f.roles != nil {
		t.Fatal("fixture assumption broken: the default federator must carry no role resolver")
	}
	k, err := f.queryKey(context.Background(), p, q, "")
	if err != nil {
		t.Fatal(err)
	}
	if k != ordinaryReadKey {
		t.Fatalf("adding the role field moved the unconfigured key: got %s, want %s", k, ordinaryReadKey)
	}
}
