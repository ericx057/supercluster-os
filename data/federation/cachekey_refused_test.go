package federation

import (
	"context"
	"testing"
)

func TestQueryKey_RefusedCallerDoesNotShareTheUnconfiguredKey(t *testing.T) {
	f, _ := isolationFederator(t, perAgentRowFilterYAML)
	ctx := context.Background()
	p := ticketAgent("agent-A")

	f.roles = nil
	unconfigured, err := f.queryKey(ctx, p, ticketQuery, "")
	if err != nil {
		t.Fatalf("unconfigured key: %v", err)
	}

	f.roles = staticRoles{}
	refused, err := f.queryKey(ctx, p, ticketQuery, "")
	if err != nil {
		t.Fatalf("refused key: %v", err)
	}

	if unconfigured == refused {
		t.Fatal("a refused caller keys the same entry as an unconfigured deployment")
	}

	f.roles = staticRoles{"agent-A": "reader"}
	allowed, err := f.queryKey(ctx, p, ticketQuery, "")
	if err != nil {
		t.Fatalf("allowed key: %v", err)
	}
	if allowed == refused {
		t.Fatal("a refused caller keys the same entry as the role it was refused")
	}
}
