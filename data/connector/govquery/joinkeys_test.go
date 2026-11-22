package govquery

import (
	"context"
	"strings"
	"testing"
)

func TestGovernedRead_AuditIsAttributedToTheAgent(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)

	if _, err := GovernedRead(context.Background(), in); err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	if aud.envs[0].AgentID != "agent-1" {
		t.Fatalf("audit AgentID = %q, want agent-1", aud.envs[0].AgentID)
	}
}

func TestGovernedRead_AuditNamesSourceAndTarget(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)

	if _, err := GovernedRead(context.Background(), in); err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	payload := string(aud.envs[0].Payload)
	if !strings.Contains(payload, " source=crm:contacts") {
		t.Fatalf("payload names no source: %q", payload)
	}
	if !strings.Contains(payload, " target=contacts") {
		t.Fatalf("payload names no target: %q", payload)
	}
}

func TestGovernedRead_AuditCarriesTheLineageIDThatWasEmitted(t *testing.T) {
	calls := 0
	in, emit, aud := baseInputs(t, &calls)

	if _, err := GovernedRead(context.Background(), in); err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	want := " lineage=" + emit.recs[0].LinkID
	if !strings.Contains(string(aud.envs[0].Payload), want) {
		t.Fatalf("audit payload %q does not carry the emitted link id %q",
			aud.envs[0].Payload, emit.recs[0].LinkID)
	}
}

func TestGovernedRead_AuditNamesThePolicyThatAllowedIt(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)

	if _, err := GovernedRead(context.Background(), in); err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	payload := string(aud.envs[0].Payload)
	if !strings.Contains(payload, " role=reader") {
		t.Fatalf("payload names no policy role: %q", payload)
	}
	if !strings.Contains(payload, " version=") {
		t.Fatalf("payload names no bundle version: %q", payload)
	}
}

func TestGovernedRead_AuditPayloadCarriesNoRowData(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)

	out, err := GovernedRead(context.Background(), in)
	if err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}
	payload := string(aud.envs[0].Payload)
	if !strings.HasPrefix(payload, out.Result.ContentSHA256+" ") {
		t.Fatalf("payload must still be headed by the content hash, got %q", payload)
	}
	for _, forbidden := range []string{"alice@example.com", "email"} {
		if strings.Contains(payload, forbidden) {
			t.Fatalf("payload leaked %q: %s", forbidden, payload)
		}
	}
}
