package federation

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func TestParcel_SealRejection_LogsTheKeyFingerprint(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	wantID := pf.sealer.KeyID()
	caller := agentPrincipal("agent-1", "crm")

	for _, tc := range []struct {
		op   string
		call func() error
	}{
		{"open", func() error {
			_, err := pf.f.Open(context.Background(), caller, "not-a-wire")
			return err
		}},
		{"handoff", func() error {
			_, err := pf.f.Handoff(context.Background(), caller, []string{"not-a-wire"}, "agent-2")
			return err
		}},
	} {
		buf := captureLogs(t)
		if err := tc.call(); err == nil {
			t.Fatalf("%s: an unopenable wire must be refused", tc.op)
		}
		logged := buf.String()
		if !strings.Contains(logged, wantID) {
			t.Errorf("%s: seal rejection must log the seal-key fingerprint %s (a key mismatch is otherwise indistinguishable from a replayed foreign wire): %s", tc.op, wantID, logged)
		}
		if !strings.Contains(logged, tc.op) {
			t.Errorf("%s: seal rejection must name the operation: %s", tc.op, logged)
		}
	}
}

func TestParcel_SealRejection_ClientMessageStaysUniform(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")

	_, err := pf.f.Open(context.Background(), caller, "not-a-wire")
	if err == nil {
		t.Fatal("expected a refusal")
	}
	if got := err.Error(); strings.Contains(got, pf.sealer.KeyID()) {
		t.Fatalf("the seal-key fingerprint must never reach the client: %q", got)
	}
}

func TestParcelPreconditions_LogTheMissingCollaborator(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate func(*Federator)
		want   string
	}{
		"no sealer":  {func(f *Federator) { f.sealer = nil }, "sealer"},
		"no gate":    {func(f *Federator) { f.gov.Gate = nil }, "policy gate"},
		"no planner": {func(f *Federator) { f.planner = nil }, "planner"},
		"no bounds":  {func(f *Federator) { f.bounds.ParcelMaxHop = 0 }, "hop/ttl"},
		"no audit":   {func(f *Federator) { f.prov.Audit = nil }, "audit sink"},
	} {
		pf := newParcelFixture(t, parcelTwoSourceYAML)
		tc.mutate(pf.f)
		buf := captureLogs(t)

		_, err := pf.f.Issue(context.Background(), agentPrincipal("agent-1", "crm"), crmQuery())
		wantCode(t, err, core.FEATURE_DISABLED)

		if logged := buf.String(); !strings.Contains(logged, tc.want) {
			t.Errorf("%s: the precondition failure must name the missing collaborator (%q) in the log: %s", name, tc.want, logged)
		}
	}
}
