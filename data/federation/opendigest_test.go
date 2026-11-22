package federation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestOpen_ReturnsKeyedParcelDigest(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")

	wire, err := pf.f.Issue(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	pc, err := pf.sealer.Open(wire)
	if err != nil {
		t.Fatalf("sealer.Open: %v", err)
	}
	want, err := pf.sealer.Digest(pc)
	if err != nil {
		t.Fatalf("sealer.Digest: %v", err)
	}

	res, err := pf.f.Open(context.Background(), caller, wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if res.ParcelDigest == "" {
		t.Fatal("Open must return the keyed parcel digest; empty means the spend has nothing to bind")
	}
	if res.ParcelDigest != want {
		t.Fatalf("digest mismatch:\n got %q\nwant %q (independently computed)", res.ParcelDigest, want)
	}

	canon, err := pc.Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}
	bare := sha256.Sum256(canon)
	if res.ParcelDigest == hex.EncodeToString(bare[:]) {
		t.Fatal("digest is a bare sha256(canonical) — an unkeyed commitment to the parcel's predicate operands")
	}
	if res.ParcelDigest == wire {
		t.Fatal("digest must not be the wire (the agent already holds that)")
	}
}

func TestQuery_CarriesNoParcelDigest(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	caller := agentPrincipal("agent-1", "crm")

	res, err := pf.f.Query(context.Background(), caller, crmQuery())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ParcelDigest != "" {
		t.Fatalf("ordinary query must carry no parcel digest, got %q", res.ParcelDigest)
	}
}
