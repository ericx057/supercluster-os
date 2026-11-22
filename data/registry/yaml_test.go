package registry

import (
	"errors"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestDecodeSourceMinimum(t *testing.T) {
	t.Parallel()
	yamlText := []byte(`
id: src-min
tenant: tenant-a
adapter_id: conformance-noop
endpoint: noop://min
secret_ref: ""
audit_level: 1
sensitivity: 2
owner: team-min
region: us-east-1
pool_config:
  max_connections: 0
  idle_timeout_sec: 0
`)
	s, err := DecodeSource(yamlText)
	if err != nil {
		t.Fatalf("DecodeSource: %v", err)
	}
	if s.ID != "src-min" {
		t.Fatalf("ID = %q want src-min", s.ID)
	}
	if s.Tenant != "tenant-a" {
		t.Fatalf("Tenant = %q want tenant-a", s.Tenant)
	}
	if s.AdapterID != core.AdapterID("conformance-noop") {
		t.Fatalf("AdapterID = %q want conformance-noop", s.AdapterID)
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("Validate on decoded Source: %v", err)
	}
}

func TestDecodeSourceRoundTrip(t *testing.T) {
	t.Parallel()
	in := Source{
		ID:          "src-rt",
		Tenant:      "tenant-a",
		DisplayName: "Round-Trip Source",
		AdapterID:   core.AdapterID("conformance-noop"),
		Endpoint:    "noop://rt",
		SecretRef:   "vault://prod/rt",
		Options: map[string]string{
			"timeout_ms": "30000",
			"tls_mode":   "require",
		},
		PoolConfig: PoolConfig{
			MaxConnections: 8,
			IdleTimeoutSec: 60,
		},
		AuditLevel:     AuditLevelDetailed,
		Sensitivity:    SensitivityRestricted,
		Owner:          "team-data",
		Region:         "us-east-1",
		AllowedRegions: []string{"us-east-1", "us-west-2"},
	}
	b, err := EncodeSource(in)
	if err != nil {
		t.Fatalf("EncodeSource: %v", err)
	}
	out, err := DecodeSource(b)
	if err != nil {
		t.Fatalf("DecodeSource: %v", err)
	}
	out.State = in.State
	out.CreatedAt = in.CreatedAt
	out.UpdatedAt = in.UpdatedAt
	out.DisabledAt = in.DisabledAt
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
	}
	if !reflect.DeepEqual(in.AllowedRegions, out.AllowedRegions) {
		t.Fatalf("AllowedRegions order not preserved: in=%v out=%v",
			in.AllowedRegions, out.AllowedRegions)
	}
}

func TestDecodeSourceRejectsUnknownFields(t *testing.T) {
	t.Parallel()
	yamlText := []byte(`
id: src-typo
tenant: tenant-a
adapter_id: conformance-noop
endpoint: noop://typo
secret_ref: ""
audit_level: 1
sensitivity: 2
owner: team
region: us-east-1
not_a_real_field: oops
`)
	_, err := DecodeSource(yamlText)
	if err == nil {
		t.Fatal("DecodeSource accepted unknown field; expected rejection")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err = %T want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Fatalf("err code = %v want INVALID_QUERY", ce.Code)
	}
}

func TestDecodeSourceParseError(t *testing.T) {
	t.Parallel()
	bad := []byte("id: src-bad\n: this is not valid: yaml\n  weird:\n  - structure\n   bad-indent")
	_, err := DecodeSource(bad)
	if err == nil {
		t.Fatal("DecodeSource accepted malformed YAML; expected rejection")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err = %T want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Fatalf("err code = %v want INVALID_QUERY", ce.Code)
	}
}
