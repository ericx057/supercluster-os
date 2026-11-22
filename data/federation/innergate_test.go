package federation

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const approvalReadYAML = `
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
`

type grantConsole struct {
	mu      sync.Mutex
	subs    []policy.ApprovalSubmission
	granted []policy.ApprovalSubmission
}

func (c *grantConsole) Submit(_ context.Context, req policy.ApprovalSubmission) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.subs = append(c.subs, req)
	return fmt.Sprintf("appr-%d", len(c.subs)), nil
}
func (*grantConsole) Decide(context.Context, string, string, string, string) error { return nil }
func (*grantConsole) DecideResolved(context.Context, string, string, policy.Resolution) error {
	return nil
}
func (*grantConsole) SweepExpired(context.Context) (int, error) { return 0, nil }

func (c *grantConsole) FindApproved(_ context.Context, req policy.ApprovalSubmission) (string, policy.Resolution, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, g := range c.granted {
		if g.Caller == req.Caller && g.Op.Source == req.Op.Source && g.Op.Table == req.Op.Table &&
			g.Op.Verb == req.Op.Verb && fmt.Sprint(g.Op.Columns, g.Op.Filters) == fmt.Sprint(req.Op.Columns, req.Op.Filters) {
			return fmt.Sprintf("granted-%d", i), policy.Resolution{Kind: policy.ResolutionGrant}, true, nil
		}
	}
	return "", policy.Resolution{}, false, nil
}

func (c *grantConsole) grant(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.granted = append(c.granted, c.subs[i])
}

func (c *grantConsole) submissions() []policy.ApprovalSubmission {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]policy.ApprovalSubmission(nil), c.subs...)
}

type decisionRecorder struct {
	mu  sync.Mutex
	evs []policy.PolicyDecisionEvent
}

func (s *decisionRecorder) OnDecision(_ context.Context, ev policy.PolicyDecisionEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, ev)
	return nil
}

func (s *decisionRecorder) events() []policy.PolicyDecisionEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]policy.PolicyDecisionEvent(nil), s.evs...)
}

type innerGatedAdapter struct {
	countingAdapter
	gate   *policy.Gate
	static policy.Caller
}

func (a *innerGatedAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	op := policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: q.Target,
		Columns: q.Projection, Filters: map[string]string{"id": "<present>"}}
	if res, _ := a.gate.CheckInner(ctx, op, a.static); !res.Allow {
		return nil, res.Err
	}
	return a.countingAdapter.Stream(ctx, conn, q)
}

func buildApprovalGate(t *testing.T, console policy.ConsoleApprovalService, sink policy.AuditSink) (*policy.Gate, *policy.Service) {
	t.Helper()
	clk := policy.NewFakeClock(time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC))
	pol, err := policy.Parse([]byte(approvalReadYAML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	bundle := policy.NewBundleFromPolicy("acme", pol.AssignRuleIDs(), []byte(approvalReadYAML), "v1")
	bundle.Role = "reader"
	env, err := policy.NewCELEnvironment(policy.WithCELTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	bridge := policy.NewApprovalBridge(console, clk)
	eng, err := policy.NewEngine(bundle, policy.WithCELEnv(env), policy.WithEngineClock(clk),
		policy.WithApprovalBridge(bridge), policy.WithAuditSink(sink))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	reg := policy.NewInMemoryKeyRegistry()
	reg.Register("op-1", pub)
	svc, err := policy.NewService(policy.WithServiceEngine(eng), policy.WithServiceKeyRegistry(reg),
		policy.WithServiceActiveKey("op-1"), policy.WithServiceApprovals(bridge), policy.WithServiceClock(clk))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	canon, err := policy.Canonicalise([]byte(approvalReadYAML))
	if err != nil {
		t.Fatalf("Canonicalise: %v", err)
	}
	if _, err := svc.Publish(context.Background(), canon, policy.Sign(canon, priv), "op-1", "acme", "reader", "v1", "test@op"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return policy.NewGate(svc), svc
}

func TestExecuteLeg_OneGrantServesRetryThroughInnerGate(t *testing.T) {
	console, sink := &grantConsole{}, &decisionRecorder{}
	gate, svc := buildApprovalGate(t, console, sink)
	boot := policy.Caller{AgentID: "data-gateway", Role: "reader", TenantID: "acme", IssuedBy: "data-gateway"}
	ad := &innerGatedAdapter{gate: gate, static: boot}
	g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
	d := testDeps(&ad.countingAdapter)
	d.Adapter, d.Caller = ad, boot
	leg := testLeg()
	leg.Query.Projection = []string{"id", "status"}
	agent7 := agent.Principal{Tenant: "acme", AgentID: "agent-7", Channel: agent.ChannelMCP, Scope: agent.Scope{All: true}, Class: agent.ClassBatch}

	_, err := executeLeg(context.Background(), g, agent7, leg, d, 100)
	wantCode(t, err, core.APPROVAL_REQUIRED)
	subs := console.submissions()
	if len(subs) != 1 || subs[0].Caller.AgentID != "agent-7" || subs[0].Caller.Channel != agent.ChannelMCP {
		t.Fatalf("want one case for agent-7 over mcp, got %+v", subs)
	}

	console.grant(0)
	if _, err := executeLeg(context.Background(), g, agent7, leg, d, 100); err != nil {
		t.Fatalf("the granted retry must be served: %v", err)
	}
	if n := len(console.submissions()); n != 1 {
		t.Fatalf("the retry filed %d cases, want the one granted case", n)
	}
	if ad.streamCalls.Load() != 1 {
		t.Fatalf("streamCalls = %d, want 1", ad.streamCalls.Load())
	}
	evs := sink.events()
	if len(evs) == 0 {
		t.Fatal("no policy decision was audited")
	}
	for _, ev := range evs {
		if ev.Caller.AgentID != "agent-7" || ev.Caller.Channel != agent.ChannelMCP {
			t.Fatalf("decision audited as %q channel %q, want agent-7 over mcp", ev.Caller.AgentID, ev.Caller.Channel)
		}
	}

	agent8 := agent7
	agent8.AgentID = "agent-8"
	_, err = executeLeg(context.Background(), g, agent8, leg, d, 100)
	wantCode(t, err, core.APPROVAL_REQUIRED)
	if ad.streamCalls.Load() != 1 {
		t.Fatal("agent-7's grant reached agent-8's read")
	}
}

func TestInnerGate_UnauthorizedReadIsReGated(t *testing.T) {
	console, sink := &grantConsole{}, &decisionRecorder{}
	gate, _ := buildApprovalGate(t, console, sink)
	boot := policy.Caller{AgentID: "data-gateway", Role: "reader", TenantID: "acme"}
	ad := &innerGatedAdapter{gate: gate, static: boot}
	q := testLeg().Query
	real := policy.Caller{AgentID: "agent-7", Role: "reader", TenantID: "acme", Channel: agent.ChannelMCP}
	cases := map[string]context.Context{
		"no marker":     context.Background(),
		"identity only": policy.WithRequestCaller(context.Background(), real),
		"other table": policy.WithAuthorizedRead(context.Background(), real,
			policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: "salaries"}),
		"other tenant": policy.WithAuthorizedRead(context.Background(),
			policy.Caller{AgentID: "agent-7", Role: "reader", TenantID: "globex"},
			policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: "contacts"}),
		"out of scope": policy.WithAuthorizedRead(context.Background(),
			policy.Caller{AgentID: "agent-7", Role: "ghost", TenantID: "acme"},
			policy.Operation{Verb: policy.VerbRead, Source: "crm", Table: "contacts"}),
	}
	for name, ctx := range cases {
		if _, err := ad.Stream(ctx, fakeConn{}, q); err == nil {
			t.Fatalf("%s: an unauthorized read reached the backend", name)
		}
	}
	if ad.streamCalls.Load() != 0 {
		t.Fatal("backend touched")
	}
	for _, s := range console.submissions() {
		if s.Caller.AgentID != "data-gateway" {
			t.Fatalf("an unauthorized read was evaluated as %q", s.Caller.AgentID)
		}
	}
}

func TestInnerCaller_IntrospectBorrowsOnlyTheChannel(t *testing.T) {
	boot := policy.Caller{AgentID: "data-gateway", Role: "reader", TenantID: "acme"}
	ctx := policy.WithRequestCaller(context.Background(),
		policy.Caller{AgentID: "agent-7", Role: "admin", TenantID: "acme", Channel: agent.ChannelMCP})
	c, authorized := policy.InnerCaller(ctx, boot, policy.Operation{Verb: policy.VerbIntrospect, Source: "crm"})
	want := boot
	want.Channel = agent.ChannelMCP
	if authorized || c != want {
		t.Fatalf("InnerCaller = %+v, %v; want %+v, false", c, authorized, want)
	}
}
