package policy

import (
	"os"
	"strings"
	"testing"
)

func TestApprovalSeamIsUnchanged(t *testing.T) {
	src, err := os.ReadFile("engine.go")
	if err != nil {
		t.Fatalf("read engine.go: %v", err)
	}
	text := string(src)

	pins := []string{
		"func (e *Engine) checkApprovalRequired(ctx context.Context, resolved ResolvedAllow, op Operation, caller Caller, auditIDs []RuleID) (Decision, bool, error) {",
		"id, settled, err := e.approvals.RequestApproval(ctx, op, caller, matching)",
		"Outcome:    OutcomeApprovalRequired,",
		"RequestApproval(ctx context.Context, op Operation, caller Caller, matchingExprs []string) (id string, resolved *Resolution, err error)",
		"return settledUnapplicable",
	}
	for _, pin := range pins {
		if !strings.Contains(text, pin) {
			t.Fatalf("engine.go no longer contains the pinned seam line:\n%s", pin)
		}
	}

	if strings.Contains(text, "data/adjudicator") {
		t.Fatal("engine.go imports the adjudicator; the dependency must run one way only")
	}
}
