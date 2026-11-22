package federation

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

type cancelAwareLineageSink struct{}

func (cancelAwareLineageSink) Append(ctx context.Context, _ lineage.Envelope) error {
	return ctx.Err()
}

func TestQuery_CallerDisconnectedMidRead_ProvenanceStillEmitted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	svc, _ := buildParcelGate(t, parcelTwoSourceYAML)
	cat := newParcelCatalog(t)
	crm := parcelDeps("crm", [][]any{{"1", "alice"}, {"2", "bob"}})
	crm.Release = cancel
	sink := &cancelAwareSink{}
	f := NewFederator(
		NewPlanner(cat, DefaultBounds()),
		Governors{Gate: policy.NewGate(svc), Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)},
		Provenance{Lineage: lineage.NewEmitter(cancelAwareLineageSink{}), Audit: sink},
		mapDeps{"crm": crm},
		cat,
		DefaultBounds(),
	)

	res, err := f.Query(ctx, agentPrincipal("agent-1", "crm"), crmQuery())
	if err != nil {
		t.Fatalf("a completed read must not fail because the caller disconnected: %v", err)
	}
	if ctx.Err() == nil {
		t.Fatal("the fixture never cancelled the caller ctx — the assertion below would be vacuous")
	}
	if res.RowCount == 0 || res.LineageID == "" {
		t.Fatalf("the read must still produce rows and a lineage id: %+v", res)
	}
	var results int
	for _, e := range sink.all() {
		if e.Topic == audit.TopicDataResult {
			results++
		}
	}
	if results != 1 {
		t.Fatalf("a completed, charged read must still be audited when the caller disconnects, got %d envelopes", results)
	}
}
