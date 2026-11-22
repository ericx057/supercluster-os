package federation

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func TestLegCaller_CopiesChannel(t *testing.T) {
	p := agentPrincipal("agent-1", "zendesk")
	p.Channel = agent.ChannelMCP
	c, err := legCaller(context.Background(), Governors{}, p, LegDeps{})
	if err != nil || c.Channel != "mcp" {
		t.Fatalf("caller=%+v err=%v", c, err)
	}
}

func TestAdmissionDenial_PayloadNamesChannel(t *testing.T) {
	sink := &countingAudit{}
	p := agentPrincipal("agent-1", "zendesk")
	p.Channel = agent.ChannelMCP
	emitAdmissionDenial(context.Background(), Provenance{Audit: sink}, p, errors.New("agent_rate_exceeded"))
	envs := sink.All()
	if len(envs) != 1 || !strings.Contains(string(envs[0].Payload), " channel=mcp") {
		t.Fatalf("envs = %+v", envs)
	}
}

func TestFederatedProvenance_PayloadNamesChannel(t *testing.T) {
	for ch, want := range map[string]string{"": " channel=sdk", agent.ChannelMCP: " channel=mcp"} {
		sink := audit.NewInMemSink()
		pv := Provenance{Lineage: lineage.NewEmitter(&memLineageSinkT{}), Audit: sink}
		p := agentPrincipal("agent-1", "s")
		p.Channel = ch
		if _, err := emitFederatedProvenance(context.Background(), pv, p, []string{"s"}, "sha", ""); err != nil {
			t.Fatal(err)
		}
		if got := string(sink.All()[0].Payload); !strings.Contains(got, want) {
			t.Fatalf("channel %q: payload %q lacks %q", ch, got, want)
		}
	}
}

func TestChannelConstraint_DeniesMCPNotSDK(t *testing.T) {
	yaml := strings.Replace(allowYAML, "            tables: [tickets]",
		"            tables: [tickets]\n            constraints: ['caller.channel != \"mcp\"']", 1)
	if yaml == allowYAML {
		t.Fatal("fixture replace did not apply")
	}
	f, _, _, _ := newTestFederatorWithPolicy(t, yaml)
	q := FederatedQuery{Targets: []Target{{Source: "zendesk", Object: "tickets", Predicates: eq("status", "open"), Fields: []string{"cust_id", "id"}}}}
	if _, err := f.Query(context.Background(), operatorPrincipal("acme"), q); err != nil {
		t.Fatalf("SDK read must pass: %v", err)
	}
	mp := operatorPrincipal("acme")
	mp.Channel = agent.ChannelMCP
	if _, err := f.Query(context.Background(), mp, q); err == nil {
		t.Fatal("MCP read must be denied by caller.channel")
	}
}

func TestLegCaller_OwnerComesFromThePrincipalOnly(t *testing.T) {
	const owner = "0123456789abcdef0123456789abcdef"
	boot := LegDeps{Caller: policy.Caller{Owner: "boot-owner"}}
	for name, tc := range map[string]struct{ ownerOf, want string }{
		"principal owner wins":         {owner, owner},
		"ownerless principal drops it": {"", ""},
	} {
		p := agentPrincipal("agent-1", "zendesk")
		p.Owner = tc.ownerOf
		c, err := legCaller(context.Background(), Governors{}, p, boot)
		if err != nil || c.Owner != tc.want {
			t.Fatalf("%s: Owner = %q (err %v), want %q", name, c.Owner, err, tc.want)
		}
	}
}
