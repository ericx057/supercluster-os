package lineage

import "testing"

const (
	fedTenant = "acme"
	fedSHA    = "b41d7c0e9a2f5836c1d4e7b0a9382f5c6d1e4b7a0938f2c5d6e1b4a7093825fc"
)

func TestFederatedResultID_IsDeterministic(t *testing.T) {
	a, err := FederatedResultID(fedTenant, fedSHA)
	if err != nil {
		t.Fatalf("FederatedResultID: %v", err)
	}
	b, err := FederatedResultID(fedTenant, fedSHA)
	if err != nil {
		t.Fatalf("FederatedResultID: %v", err)
	}
	if a != b {
		t.Fatalf("same read derived two ids: %q vs %q", a, b)
	}
	if err := a.Validate(); err != nil {
		t.Fatalf("derived id is not a canonical v4: %v", err)
	}
}

func TestFederatedResultID_VariesWithEveryInput(t *testing.T) {
	base, _ := FederatedResultID(fedTenant, fedSHA)

	otherTenant, _ := FederatedResultID("globex", fedSHA)
	if otherTenant == base {
		t.Error("two tenants derived the same merged result id")
	}
	otherSHA, _ := FederatedResultID(fedTenant, "0"+fedSHA[1:])
	if otherSHA == base {
		t.Error("two different merged hashes derived the same id")
	}
}

func TestFederatedLegResultID_IsPerRead(t *testing.T) {
	a, err := FederatedLegResultID(fedTenant, "warehouse", fedSHA)
	if err != nil {
		t.Fatalf("FederatedLegResultID: %v", err)
	}
	if err := a.Validate(); err != nil {
		t.Fatalf("derived leg id is not a canonical v4: %v", err)
	}
	again, _ := FederatedLegResultID(fedTenant, "warehouse", fedSHA)
	if a != again {
		t.Fatal("the same leg of the same read derived two ids")
	}
	otherRead, _ := FederatedLegResultID(fedTenant, "warehouse", "0"+fedSHA[1:])
	if otherRead == a {
		t.Error("the same source in two different reads shares a leg id")
	}
	otherSource, _ := FederatedLegResultID(fedTenant, "billing", fedSHA)
	if otherSource == a {
		t.Error("two sources in one read share a leg id")
	}
}

func TestFederatedIDs_MergedAndLegNeverCollide(t *testing.T) {
	merged, _ := FederatedResultID(fedTenant, fedSHA)
	leg, _ := FederatedLegResultID(fedTenant, fedTenant, fedSHA)
	if merged == leg {
		t.Fatal("the merged result and a leg derived the same id")
	}
}

func TestDeriveResultID_PartsCannotRunTogether(t *testing.T) {
	a, err := deriveResultID(federatedLegDomain, "ab", "c")
	if err != nil {
		t.Fatalf("deriveResultID: %v", err)
	}
	b, err := deriveResultID(federatedLegDomain, "a", "bc")
	if err != nil {
		t.Fatalf("deriveResultID: %v", err)
	}
	if a == b {
		t.Fatal("adjacent parts ran together: ('ab','c') and ('a','bc') derived one id")
	}
}

func TestDeriveResultID_RefusesEmptyParts(t *testing.T) {
	if _, err := FederatedResultID("", fedSHA); err == nil {
		t.Error("empty tenant should be refused")
	}
	if _, err := FederatedResultID(fedTenant, ""); err == nil {
		t.Error("empty merged hash should be refused")
	}
	if _, err := FederatedLegResultID(fedTenant, "  ", fedSHA); err == nil {
		t.Error("blank source should be refused")
	}
}

func TestFederatedIDs_DoNotCollideWithParcelIDs(t *testing.T) {
	parcel, err := ResultIDFromDigest(fedSHA)
	if err != nil {
		t.Fatalf("ResultIDFromDigest: %v", err)
	}
	merged, _ := FederatedResultID(fedTenant, fedSHA)
	leg, _ := FederatedLegResultID(fedTenant, "warehouse", fedSHA)
	if parcel == merged || parcel == leg {
		t.Fatal("a federated id collided with a parcel id derived from the same digest")
	}
}
