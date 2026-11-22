package federation

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func agentScopedGrantYAML(expires time.Time) string {
	return fmt.Sprintf(`
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
          - verb: read
            tables: "*"
            audit_required: true
            grant_id: bg-solo
            grant_agent_id: agent-A
            grant_expires_at: %s
`, expires.UTC().Format(time.RFC3339))
}

func TestGrantAgentCache_ScopedGrantIsNotSharedAcrossAgents(t *testing.T) {
	f, backend := isolationFederator(t, agentScopedGrantYAML(time.Now().Add(time.Hour)))
	ctx := context.Background()

	if _, err := f.Query(ctx, ticketAgent("agent-A"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Query(ctx, ticketAgent("agent-B"), ticketQuery); err != nil {
		t.Fatal(err)
	}
	if backend.Calls() != 2 {
		t.Fatalf("backend calls = %d, want 2: a grant scoped to agent-A was folded onto the "+
			"same cache entry as agent-B, and a hit skips the gate — this is the shape of "+
			"the cross-agent leak this tree already shipped once", backend.Calls())
	}
}

func TestGrantAgentCache_NeitherAgentGetsAKeyWhileTheGrantStands(t *testing.T) {
	f, _ := isolationFederator(t, agentScopedGrantYAML(time.Now().Add(time.Hour)))
	for _, id := range []string{"agent-A", "agent-B"} {
		p := agent.Principal{Tenant: "acme", AgentID: id, Scope: agent.Scope{Sources: []string{"zendesk"}}}
		if _, err := f.queryKey(context.Background(), p, ticketQuery, ""); !errors.Is(err, errUncacheable) {
			t.Fatalf("%s: err = %v, want errUncacheable", id, err)
		}
	}
}

func TestGrantAgentCache_SharingResumesWithNoGrant(t *testing.T) {
	f, backend := isolationFederator(t, `
schema_version: 1
agents:
  reader:
    sources:
      zendesk:
        operations:
          - verb: read
            tables: [tickets]
`)
	ctx := context.Background()
	for _, id := range []string{"agent-A", "agent-B"} {
		if _, err := f.Query(ctx, ticketAgent(id), ticketQuery); err != nil {
			t.Fatal(err)
		}
	}
	if backend.Calls() != 1 {
		t.Fatalf("backend calls = %d, want 1: two agents alike under one role must still "+
			"share an entry, or the grant tests above prove only that nothing caches",
			backend.Calls())
	}
}
