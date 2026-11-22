package federation

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func grantedReadYAML(expires time.Time) string {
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
            grant_id: bg-1
            grant_expires_at: %s
`, expires.UTC().Format(time.RFC3339))
}

func TestGrantCache_UngrantedReadIsCachedOnce(t *testing.T) {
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
	for i := 0; i < 2; i++ {
		if _, err := f.Query(ctx, ticketAgent("agent-A"), ticketQuery); err != nil {
			t.Fatal(err)
		}
	}
	if backend.Calls() != 1 {
		t.Fatalf("backend calls = %d, want 1: the control must cache, or the grant tests "+
			"below prove nothing", backend.Calls())
	}
}

func TestGrantCache_LiveGrantReExecutesEveryRead(t *testing.T) {
	f, backend := isolationFederator(t, grantedReadYAML(time.Now().Add(time.Hour)))
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := f.Query(ctx, ticketAgent("agent-A"), ticketQuery); err != nil {
			t.Fatal(err)
		}
	}
	if backend.Calls() != 2 {
		t.Fatalf("backend calls = %d, want 2: a read widened by a break-glass grant was "+
			"CACHED. A hit skips the gate, so the next identical read would still be "+
			"served the widened rows after the grant was revoked or lapsed",
			backend.Calls())
	}
}

func TestGrantCache_QueryKeyRefusesAKeyWhileAGrantStands(t *testing.T) {
	f, _ := isolationFederator(t, grantedReadYAML(time.Now().Add(time.Hour)))
	p := agent.Principal{Tenant: "acme", AgentID: "agent-A", Scope: agent.Scope{Sources: []string{"zendesk"}}}

	if _, err := f.queryKey(context.Background(), p, ticketQuery, ""); !errors.Is(err, errUncacheable) {
		t.Fatalf("err = %v, want errUncacheable: the grant window closes on a clock no "+
			"request-shaped key carries, so no key is sufficient", err)
	}
}

func TestGrantCache_LapsedGrantStillInTheBundleStaysUncacheable(t *testing.T) {
	f, _ := isolationFederator(t, grantedReadYAML(time.Now().Add(-time.Hour)))
	p := agent.Principal{Tenant: "acme", AgentID: "agent-A", Scope: agent.Scope{Sources: []string{"zendesk"}}}

	if _, err := f.queryKey(context.Background(), p, ticketQuery, ""); !errors.Is(err, errUncacheable) {
		t.Fatalf("err = %v, want errUncacheable: the rule is still in the bundle, and a "+
			"cache that resumed on the clock alone would store entries the gate no "+
			"longer agrees with", err)
	}
}
