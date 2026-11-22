package federation

import (
	"context"
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

type recordingLineage struct{ recs []lineage.LinkRecord }

func (r *recordingLineage) Emit(_ context.Context, rec lineage.LinkRecord) error {
	r.recs = append(r.recs, rec)
	return nil
}

func (r *recordingLineage) edgesTo(id lineage.ResultID) []lineage.LinkRecord {
	var out []lineage.LinkRecord
	for _, rec := range r.recs {
		if rec.MutationResultID == id {
			out = append(out, rec)
		}
	}
	return out
}

func mustID(t *testing.T, digest string) lineage.ResultID {
	t.Helper()
	id, err := lineage.ResultIDFromDigest(digest)
	if err != nil {
		t.Fatalf("ResultIDFromDigest(%q): %v", digest, err)
	}
	return id
}

func TestParcelChain_IssueToSpendIsReconstructable(t *testing.T) {
	rec := &recordingLineage{}
	fx := floorFixture(t, core.SensitivityInternal,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))
	fx.f.prov.Lineage = rec

	issuer := agentPrincipal("agent-1", "crm", "hr")
	parent, err := fx.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	child, err := fx.f.Delegate(context.Background(), issuer, []string{parent}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	if _, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(child, "agent-1")); err != nil {
		t.Fatalf("Spend: %v", err)
	}

	childDigest := digestOf(t, fx, child)
	effectNode := mustID(t, spendEffectDigest(childDigest))

	spendEdges := rec.edgesTo(effectNode)
	if len(spendEdges) != 1 {
		t.Fatalf("want exactly one edge into the spend's effect node, got %d", len(spendEdges))
	}
	if got := spendEdges[0].DerivedFrom; len(got) != 1 || got[0] != mustID(t, childDigest) {
		t.Fatalf("the effect must derive from the delegated parcel, got %v", got)
	}

	delegateEdges := rec.edgesTo(mustID(t, childDigest))
	if len(delegateEdges) != 1 {
		t.Fatalf("want exactly one edge into the delegated parcel, got %d", len(delegateEdges))
	}
	parentDigest := digestOf(t, fx, parent)
	if got := delegateEdges[0].DerivedFrom; len(got) != 1 || got[0] != mustID(t, parentDigest) {
		t.Fatalf("the delegated parcel must derive from the issued one, got %v", got)
	}
}

func TestParcelChain_CarriesNoOperands(t *testing.T) {
	rec := &recordingLineage{}
	fx := floorFixture(t, core.SensitivityInternal,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))
	fx.f.prov.Lineage = rec

	issuer := agentPrincipal("agent-1", "crm", "hr")
	parent, err := fx.f.Issue(context.Background(), issuer, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	child, err := fx.f.Delegate(context.Background(), issuer, []string{parent}, svcAgent)
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	if _, err := fx.f.Spend(context.Background(), svcPrincipal(), crmSpend(child, "agent-1")); err != nil {
		t.Fatalf("Spend: %v", err)
	}
	var parcelEdges int
	for _, r := range rec.recs {
		if r.Source == "parcel" {
			parcelEdges++
		}
	}
	if parcelEdges < 2 {
		t.Fatalf("want the delegate AND spend edges, got %d parcel edges of %d records", parcelEdges, len(rec.recs))
	}

	banned := []string{"crm", "contacts", "name", "hr"}
	for _, r := range rec.recs {
		hay := strings.ToLower(string(r.MutationResultID) + " " + r.Tenant + " " + r.Source + " " + r.Operation + " " + r.Target)
		for _, d := range r.DerivedFrom {
			hay += " " + string(d)
		}
		for _, b := range banned {
			if strings.Contains(hay, b) {
				t.Fatalf("lineage record leaked the operand %q: %+v", b, r)
			}
		}
	}
}

func TestParcelChain_SeparatelySealedChainsCannotBeJoined(t *testing.T) {
	recA := &recordingLineage{}
	fxA := floorFixture(t, core.SensitivityInternal,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))
	fxA.f.prov.Lineage = recA
	wireA, err := fxA.f.Issue(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmQuery())
	if err != nil {
		t.Fatalf("Issue A: %v", err)
	}
	if _, err := fxA.f.Delegate(context.Background(), agentPrincipal("agent-1", "crm", "hr"), []string{wireA}, svcAgent); err != nil {
		t.Fatalf("Delegate A: %v", err)
	}

	recB := &recordingLineage{}
	fxB := floorFixture(t, core.SensitivityInternal,
		a2aServiceBounds(core.SensitivityConfidential, core.SensitivityPublic, svcAgent, "crm", "hr"))
	fxB.f.prov.Lineage = recB
	wireB, err := fxB.f.Issue(context.Background(), agentPrincipal("agent-1", "crm", "hr"), crmQuery())
	if err != nil {
		t.Fatalf("Issue B: %v", err)
	}
	if _, err := fxB.f.Delegate(context.Background(), agentPrincipal("agent-1", "crm", "hr"), []string{wireB}, svcAgent); err != nil {
		t.Fatalf("Delegate B: %v", err)
	}

	if len(recA.recs) == 0 || len(recB.recs) == 0 {
		t.Fatal("both sides must emit, or this passes vacuously")
	}
	parcelsA := parcelRecords(recA.recs)
	parcelsB := parcelRecords(recB.recs)
	if len(parcelsA) == 0 || len(parcelsB) == 0 {
		t.Fatal("both sides must emit a parcel record, or this passes vacuously")
	}
	for _, a := range parcelsA {
		for _, b := range parcelsB {
			if a.MutationResultID == b.MutationResultID {
				t.Fatalf("two separately-sealed parcels produced the same node %q — the chains are joinable", a.MutationResultID)
			}
		}
	}
}

func parcelRecords(recs []lineage.LinkRecord) []lineage.LinkRecord {
	out := make([]lineage.LinkRecord, 0, len(recs))
	for _, r := range recs {
		if r.Source == "parcel" {
			out = append(out, r)
		}
	}
	return out
}

func TestParcelChain_FederatedNodesSeparateAcrossTenants(t *testing.T) {
	const mergedSHA = "sha-identical-content"
	acme, err := lineage.FederatedResultID("acme", mergedSHA)
	if err != nil {
		t.Fatalf("FederatedResultID: %v", err)
	}
	globex, err := lineage.FederatedResultID("globex", mergedSHA)
	if err != nil {
		t.Fatalf("FederatedResultID: %v", err)
	}
	if acme == globex {
		t.Fatal("two tenants reading identical content share a federated node")
	}
	legA, _ := lineage.FederatedLegResultID("acme", "crm", mergedSHA)
	legB, _ := lineage.FederatedLegResultID("globex", "crm", mergedSHA)
	if legA == legB {
		t.Fatal("two tenants share a federated leg node")
	}
}

func digestOf(t *testing.T, fx parcelFixture, wire string) string {
	t.Helper()
	pc, err := fx.sealer.Open(wire)
	if err != nil {
		t.Fatalf("open wire: %v", err)
	}
	d, err := fx.sealer.Digest(pc)
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	return d
}
