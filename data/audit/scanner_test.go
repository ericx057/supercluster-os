package audit

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	canaryEmail   = "alice@example.com"
	canaryUUID    = "550e8400-e29b-41d4-a716-446655440000"
	canaryCard    = "4111111111111111"
	canaryPhone   = "5551234567890"
	canaryBareHex = "abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdef0123"
)

func freshScanner() ContentScanner {
	return NewContentScanner()
}

func scan(t *testing.T, s ContentScanner, e any) *core.Error {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := s.Scan(b); err != nil {
		ce, ok := err.(*core.Error)
		if !ok {
			t.Fatalf("expected *core.Error, got %T: %v", err, err)
		}
		return ce
	}
	return nil
}

func baseIntent() DataIntentEvent {
	return DataIntentEvent{
		EventID:        "01HXAA000000000000000000IN",
		TenantID:       "tenant-a",
		PrincipalID:    "svc-orchestrator",
		SourceID:       "src-1",
		AdapterID:      core.AdapterID("noop"),
		AdapterVersion: "0.0.1",
		Operation:      "select",
		Target:         "orders",
		PolicyVersion:  42,
		QueryHash:      "sha256:" + strings.Repeat("0", 64),
		Timestamp:      time.Date(2026, 5, 11, 0, 0, 0, 0, time.UTC),
	}
}

func TestScanner_RejectsUUIDInMetadataValue(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.PrincipalID = canaryUUID
	ce := scan(t, s, e)
	if ce == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %s", ce.Code)
	}
}

func TestScanner_RejectsEmailInMetadataValue(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.PrincipalID = canaryEmail
	ce := scan(t, s, e)
	if ce == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %s", ce.Code)
	}
}

func TestScanner_RejectsCreditCardInMetadataValue(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.PrincipalID = canaryCard
	ce := scan(t, s, e)
	if ce == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %s", ce.Code)
	}
}

func TestScanner_AllowsSha256Hash(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.QueryHash = "sha256:" + strings.Repeat("a", 64)
	if ce := scan(t, s, e); ce != nil {
		t.Fatalf("expected clean event, got rejection: %v", ce)
	}
}

func TestScanner_RejectsRawSha256ButNotPrefixed(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.QueryHash = canaryBareHex
	ce := scan(t, s, e)
	if ce == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %s", ce.Code)
	}
}

func TestScanner_RejectionErrorDoesNotEchoValue(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.PrincipalID = canaryEmail
	ce := scan(t, s, e)
	if ce == nil {
		t.Fatal("expected scanner rejection, got nil")
	}

	surfaces := []string{ce.Error(), ce.String(), strings.Join(ce.FieldKeys, ",")}
	if b, err := json.Marshal(ce); err == nil {
		surfaces = append(surfaces, string(b))
	}
	if u := errors.Unwrap(ce); u != nil {
		surfaces = append(surfaces, u.Error())
	}
	for _, surf := range surfaces {
		if strings.Contains(surf, "alice") {
			t.Errorf("scanner echoed canary value: %q", surf)
		}
		if strings.Contains(surf, canaryEmail) {
			t.Errorf("scanner echoed canary value: %q", surf)
		}
	}
}

func TestScanner_AcceptsCleanEvent(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	if ce := scan(t, s, e); ce != nil {
		t.Fatalf("clean event rejected: %v (fields=%v)", ce, ce.FieldKeys)
	}
}

func TestScanner_RejectsValueViaQueryHashIfBareHash(t *testing.T) {
	t.Parallel()
	s := freshScanner()
	e := baseIntent()
	e.QueryHash = canaryBareHex
	ce := scan(t, s, e)
	if ce == nil {
		t.Fatal("expected scanner rejection of bare hex QueryHash, got nil")
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %s", ce.Code)
	}
}
