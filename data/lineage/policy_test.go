package lineage

import (
	"errors"
	"strings"
	"testing"
)

func mustNewResultID(t *testing.T) ResultID {
	t.Helper()
	id, err := NewResultID()
	if err != nil {
		t.Fatalf("NewResultID: %v", err)
	}
	return id
}

func TestCheckMutationLineage_NotRequired_Passes(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: false, RoleID: "reader"}
	if err := CheckMutationLineage(req, nil); err != nil {
		t.Fatalf("CheckMutationLineage(not required, nil) = %v, want nil", err)
	}
	if err := CheckMutationLineage(req, []ResultID{}); err != nil {
		t.Fatalf("CheckMutationLineage(not required, empty) = %v, want nil", err)
	}
}

func TestCheckMutationLineage_NotRequired_PassesWithDerivedFrom(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: false, RoleID: "reader"}
	derivedFrom := []ResultID{mustNewResultID(t), mustNewResultID(t)}
	if err := CheckMutationLineage(req, derivedFrom); err != nil {
		t.Fatalf("CheckMutationLineage(not required, valid IDs) = %v, want nil", err)
	}
}

func TestCheckMutationLineage_Required_EmptyDeniedWithRole(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: true, RoleID: "writer-prod"}
	err := CheckMutationLineage(req, []ResultID{})
	if err == nil {
		t.Fatal("CheckMutationLineage(required, empty) = nil, want error")
	}
	if !errors.Is(err, ErrLineageRequired) {
		t.Fatalf("err = %v, want errors.Is(ErrLineageRequired) = true", err)
	}
	if !strings.Contains(err.Error(), "writer-prod") {
		t.Fatalf("err = %q, want error message to include role id %q", err.Error(), "writer-prod")
	}
}

func TestCheckMutationLineage_Required_NilSliceDenied(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: true, RoleID: "writer"}
	err := CheckMutationLineage(req, nil)
	if err == nil {
		t.Fatal("CheckMutationLineage(required, nil) = nil, want error")
	}
	if !errors.Is(err, ErrLineageRequired) {
		t.Fatalf("err = %v, want errors.Is(ErrLineageRequired) = true", err)
	}
}

func TestCheckMutationLineage_Required_AllValidPasses(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: true, RoleID: "writer"}
	derivedFrom := []ResultID{mustNewResultID(t), mustNewResultID(t)}
	if err := CheckMutationLineage(req, derivedFrom); err != nil {
		t.Fatalf("CheckMutationLineage(required, two valid IDs) = %v, want nil", err)
	}
}

func TestCheckMutationLineage_Required_InvalidEntryDenied(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: true, RoleID: "writer"}
	derivedFrom := []ResultID{
		mustNewResultID(t),
		ResultID("not-a-uuid"),
	}
	err := CheckMutationLineage(req, derivedFrom)
	if err == nil {
		t.Fatal("CheckMutationLineage(required, invalid entry at index 1) = nil, want error")
	}
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("err = %v, want errors.Is(ErrInvalidResultID) = true", err)
	}
	if !strings.Contains(err.Error(), "1") {
		t.Fatalf("err = %q, want error message to mention index %q", err.Error(), "1")
	}
}

func TestCheckMutationLineage_Required_FirstInvalidShortCircuits(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: true, RoleID: "writer"}
	derivedFrom := []ResultID{
		ResultID("BAD"),
		ResultID(""),
	}
	err := CheckMutationLineage(req, derivedFrom)
	if err == nil {
		t.Fatal("CheckMutationLineage(required, first invalid) = nil, want error")
	}
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("err = %v, want errors.Is(ErrInvalidResultID) = true", err)
	}
	if !strings.Contains(err.Error(), "0") {
		t.Fatalf("err = %q, want error message to mention index 0 (first-failure short-circuit)", err.Error())
	}
	if strings.Contains(err.Error(), "index=1") || strings.Contains(err.Error(), "index 1") {
		t.Fatalf("err = %q, must NOT reach index 1 (short-circuit broken)", err.Error())
	}
}

func TestCheckMutationLineage_PurityAndDeterminism(t *testing.T) {
	req := RoleLineageRequirement{RequireLineage: true, RoleID: "writer"}
	derivedFrom := []ResultID{mustNewResultID(t)}

	err1 := CheckMutationLineage(req, derivedFrom)
	err2 := CheckMutationLineage(req, derivedFrom)
	if err1 != nil || err2 != nil {
		t.Fatalf("CheckMutationLineage twice: err1=%v err2=%v, want both nil", err1, err2)
	}

	denyReq := RoleLineageRequirement{RequireLineage: true, RoleID: "denied"}
	dErr1 := CheckMutationLineage(denyReq, nil)
	dErr2 := CheckMutationLineage(denyReq, nil)
	if !errors.Is(dErr1, ErrLineageRequired) || !errors.Is(dErr2, ErrLineageRequired) {
		t.Fatalf("deny path not deterministic: dErr1=%v dErr2=%v", dErr1, dErr2)
	}
}
