package federation

import (
	"context"
	"sync"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

type cancelAwareSink struct {
	mu   sync.Mutex
	envs []audit.Envelope
}

func (s *cancelAwareSink) Append(ctx context.Context, env audit.Envelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.envs = append(s.envs, env)
	return nil
}

func (s *cancelAwareSink) all() []audit.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]audit.Envelope(nil), s.envs...)
}

func sealParentFor(t *testing.T, s *parcel.Sealer, bearer string) string {
	t.Helper()
	wire, err := s.Seal(parcel.Parcel{
		V: parcel.Version, Tenant: "acme", Bearer: bearer,
		Accesses: parcel.AccessSet{{Source: "crm", Table: "contacts", Columns: []string{"id", "name"}, Limit: 10}},
		Hop:      0, Exp: time.Now().UTC().Add(1 * time.Hour),
	})
	if err != nil {
		t.Fatalf("Seal parent: %v", err)
	}
	return wire
}

func TestHandoff_CallerCancelled_MovementStillAudited(t *testing.T) {
	sink := &cancelAwareSink{}
	pf := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{Audit: sink})
	parent := sealParentFor(t, pf.sealer, "agent-1")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	wire, err := pf.f.Handoff(ctx, agentPrincipal("agent-1", "crm"), []string{parent}, "agent-2")
	if err != nil {
		t.Fatalf("Handoff must not fail because the caller disconnected: %v", err)
	}
	if wire == "" {
		t.Fatal("Handoff returned an empty wire")
	}
	envs := movementEnvelopes(sink.all())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope for a completed handoff, got %d", len(envs))
	}
}

func TestHandoff_CallerCancelled_DenialStillAudited(t *testing.T) {
	sink := &cancelAwareSink{}
	pf := newParcelFixtureWithProvenance(t, parcelTwoSourceYAML, Provenance{Audit: sink})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := pf.f.Handoff(ctx, operatorPrincipal("acme"), []string{"whatever"}, "agent-2")
	wantCode(t, err, core.PERMISSION_DENIED)

	envs := movementEnvelopes(sink.all())
	if len(envs) != 1 {
		t.Fatalf("want exactly 1 movement envelope for a denied handoff, got %d", len(envs))
	}
}
