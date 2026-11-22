package residency

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func mustRegion(t *testing.T, s string) Region {
	t.Helper()
	r, err := NewRegion(s)
	if err != nil {
		t.Fatalf("mustRegion(%q): %v", s, err)
	}
	return r
}

func TestNewRegion_HappyPath(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want string
	}{
		{"us-east-1", "us-east-1"},
		{" us-east-1 ", "us-east-1"},
		{"US-EAST-1", "us-east-1"},
		{"  eu-west-2\t", "eu-west-2"},
		{"ap-southeast-1", "ap-southeast-1"},
		{"a", "a"},
		{"0", "0"},
		{"r1", "r1"},
	}
	for _, c := range cases {
		t.Run(c.in, func(t *testing.T) {
			r, err := NewRegion(c.in)
			if err != nil {
				t.Fatalf("NewRegion(%q) err: %v", c.in, err)
			}
			if r.String() != c.want {
				t.Fatalf("NewRegion(%q) = %q want %q", c.in, r.String(), c.want)
			}
			if err := r.Validate(); err != nil {
				t.Fatalf("Validate(%q): %v", c.in, err)
			}
		})
	}
}

func TestNewRegion_Rejects(t *testing.T) {
	t.Parallel()
	cases := []string{
		"",
		" ",
		"\t",
		"us east 1",
		"US_EAST",
		"us-east-1!",
		"us-east-é",
		"us\teast",
		"us east",
		"US.EAST.1",
		"region/one",
		"us east\t1",
	}
	for _, in := range cases {
		t.Run("reject_"+in, func(t *testing.T) {
			if _, err := NewRegion(in); err == nil {
				t.Fatalf("NewRegion(%q) expected error", in)
			}
		})
	}
}

func TestRegion_Validate(t *testing.T) {
	t.Parallel()
	var zero Region
	if err := zero.Validate(); err == nil {
		t.Fatalf("zero Region.Validate(): expected error")
	}
	r, err := NewRegion("us-east-1")
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := r.Validate(); err != nil {
		t.Fatalf("valid Region.Validate(): %v", err)
	}
}

func TestRegion_String(t *testing.T) {
	t.Parallel()
	r := mustRegion(t, "eu-west-1")
	if got := r.String(); got != "eu-west-1" {
		t.Fatalf("String() = %q want eu-west-1", got)
	}
}

func TestRegion_Validate_RejectsBadAlphabet(t *testing.T) {
	t.Parallel()
	cases := []Region{"us east", "US-EAST", "us-east-1!"}
	for _, r := range cases {
		t.Run(string(r), func(t *testing.T) {
			if err := r.Validate(); err == nil {
				t.Fatalf("Region(%q).Validate(): want error", r)
			}
		})
	}
}

func TestResidencyPolicy_Validate(t *testing.T) {
	t.Parallel()
	primary := mustRegion(t, "us-east-1")
	other := mustRegion(t, "us-west-2")
	audit := mustRegion(t, "eu-central-1")

	cases := []struct {
		name    string
		p       ResidencyPolicy
		wantErr bool
		want    string
	}{
		{
			name: "happy",
			p: ResidencyPolicy{
				Tenant:             "tenant-a",
				Primary:            primary,
				AllowedRegions:     []Region{primary, other},
				AuditExportRegions: []Region{audit},
			},
		},
		{
			name: "audit_regions_optional",
			p: ResidencyPolicy{
				Tenant:         "tenant-a",
				Primary:        primary,
				AllowedRegions: []Region{primary},
			},
		},
		{
			name: "empty_tenant",
			p: ResidencyPolicy{
				Primary:        primary,
				AllowedRegions: []Region{primary},
			},
			wantErr: true,
			want:    "tenant",
		},
		{
			name: "whitespace_tenant",
			p: ResidencyPolicy{
				Tenant:         "   ",
				Primary:        primary,
				AllowedRegions: []Region{primary},
			},
			wantErr: true,
			want:    "tenant",
		},
		{
			name: "empty_primary",
			p: ResidencyPolicy{
				Tenant:         "tenant-a",
				AllowedRegions: []Region{primary},
			},
			wantErr: true,
			want:    "primary",
		},
		{
			name: "invalid_primary",
			p: ResidencyPolicy{
				Tenant:         "tenant-a",
				Primary:        Region("us east"),
				AllowedRegions: []Region{primary},
			},
			wantErr: true,
			want:    "primary",
		},
		{
			name: "empty_allowed",
			p: ResidencyPolicy{
				Tenant:  "tenant-a",
				Primary: primary,
			},
			wantErr: true,
			want:    "allowed_regions",
		},
		{
			name: "primary_not_in_allowed",
			p: ResidencyPolicy{
				Tenant:         "tenant-a",
				Primary:        primary,
				AllowedRegions: []Region{other},
			},
			wantErr: true,
			want:    "primary",
		},
		{
			name: "duplicate_allowed",
			p: ResidencyPolicy{
				Tenant:         "tenant-a",
				Primary:        primary,
				AllowedRegions: []Region{primary, primary},
			},
			wantErr: true,
			want:    "allowed_regions",
		},
		{
			name: "invalid_allowed_entry",
			p: ResidencyPolicy{
				Tenant:         "tenant-a",
				Primary:        primary,
				AllowedRegions: []Region{primary, Region("")},
			},
			wantErr: true,
			want:    "allowed_regions",
		},
		{
			name: "invalid_audit_entry",
			p: ResidencyPolicy{
				Tenant:             "tenant-a",
				Primary:            primary,
				AllowedRegions:     []Region{primary},
				AuditExportRegions: []Region{Region("")},
			},
			wantErr: true,
			want:    "audit_export_regions",
		},
		{
			name: "duplicate_audit_entry",
			p: ResidencyPolicy{
				Tenant:             "tenant-a",
				Primary:            primary,
				AllowedRegions:     []Region{primary},
				AuditExportRegions: []Region{audit, audit},
			},
			wantErr: true,
			want:    "audit_export_regions",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.p.Validate()
			if c.wantErr {
				if err == nil {
					t.Fatalf("Validate(): expected error")
				}
				var ce *core.Error
				if !errors.As(err, &ce) {
					t.Fatalf("Validate(): want *core.Error, got %T", err)
				}
				if ce.Code != core.INVALID_QUERY {
					t.Fatalf("Validate(): code = %v want INVALID_QUERY", ce.Code)
				}
				if !strings.Contains(ce.Error(), c.want) {
					t.Fatalf("Validate(): error %q does not name field %q", ce.Error(), c.want)
				}
				if c.p.Tenant != "" && c.p.Tenant != "   " &&
					strings.Contains(ce.Error(), c.p.Tenant) {
					t.Fatalf("Validate(): error leaks tenant value %q", c.p.Tenant)
				}
			} else if err != nil {
				t.Fatalf("Validate(): unexpected %v", err)
			}
		})
	}
}

func TestResidencyPolicy_Clone_DeepCopy(t *testing.T) {
	t.Parallel()
	primary := mustRegion(t, "us-east-1")
	other := mustRegion(t, "us-west-2")
	audit := mustRegion(t, "eu-central-1")
	original := ResidencyPolicy{
		Tenant:             "tenant-a",
		Primary:            primary,
		AllowedRegions:     []Region{primary, other},
		AuditExportRegions: []Region{audit},
		ReplicationOptIn:   true,
	}
	clone := original.Clone()
	if !reflect.DeepEqual(original, clone) {
		t.Fatalf("Clone() not equal: orig=%v clone=%v", original, clone)
	}

	clone.AllowedRegions = append(clone.AllowedRegions, mustRegion(t, "ap-south-1"))
	clone.AuditExportRegions = append(clone.AuditExportRegions, mustRegion(t, "ap-south-1"))
	if len(original.AllowedRegions) != 2 {
		t.Fatalf("Clone(): append to clone AllowedRegions mutated original (len=%d)", len(original.AllowedRegions))
	}
	if len(original.AuditExportRegions) != 1 {
		t.Fatalf("Clone(): append to clone AuditExportRegions mutated original (len=%d)", len(original.AuditExportRegions))
	}

	clone2 := original.Clone()
	if len(clone2.AllowedRegions) > 0 {
		clone2.AllowedRegions[0] = mustRegion(t, "zz-zone-9")
	}
	if original.AllowedRegions[0] != primary {
		t.Fatalf("Clone(): index mutation bled into original")
	}
}

func TestResidencyPolicy_Clone_NilSlices(t *testing.T) {
	t.Parallel()
	primary := mustRegion(t, "us-east-1")
	original := ResidencyPolicy{
		Tenant:         "tenant-a",
		Primary:        primary,
		AllowedRegions: []Region{primary},
	}
	clone := original.Clone()
	if clone.AuditExportRegions != nil {
		t.Fatalf("Clone(): nil AuditExportRegions became %v", clone.AuditExportRegions)
	}
	if !reflect.DeepEqual(original, clone) {
		t.Fatalf("Clone(): not equal")
	}
}

func TestResidencyPolicy_Allows(t *testing.T) {
	t.Parallel()
	primary := mustRegion(t, "us-east-1")
	other := mustRegion(t, "us-west-2")
	audit := mustRegion(t, "eu-central-1")
	stranger := mustRegion(t, "ap-south-1")
	p := ResidencyPolicy{
		Tenant:             "tenant-a",
		Primary:            primary,
		AllowedRegions:     []Region{primary, other},
		AuditExportRegions: []Region{audit},
	}
	if !p.Allows(primary) {
		t.Fatalf("Allows(primary): want true")
	}
	if !p.Allows(other) {
		t.Fatalf("Allows(other): want true")
	}
	if p.Allows(stranger) {
		t.Fatalf("Allows(stranger): want false")
	}
	if p.Allows(audit) {
		t.Fatalf("Allows(audit-only): want false")
	}
	if p.Allows(Region("")) {
		t.Fatalf("Allows(empty): want false")
	}
}

func TestResidencyPolicy_AllowsAuditExport(t *testing.T) {
	t.Parallel()
	primary := mustRegion(t, "us-east-1")
	other := mustRegion(t, "us-west-2")
	audit := mustRegion(t, "eu-central-1")
	stranger := mustRegion(t, "ap-south-1")
	p := ResidencyPolicy{
		Tenant:             "tenant-a",
		Primary:            primary,
		AllowedRegions:     []Region{primary, other},
		AuditExportRegions: []Region{audit},
	}
	if !p.AllowsAuditExport(primary) {
		t.Fatalf("AllowsAuditExport(primary): want true")
	}
	if !p.AllowsAuditExport(other) {
		t.Fatalf("AllowsAuditExport(allowed): want true")
	}
	if !p.AllowsAuditExport(audit) {
		t.Fatalf("AllowsAuditExport(audit-only): want true")
	}
	if p.AllowsAuditExport(stranger) {
		t.Fatalf("AllowsAuditExport(stranger): want false")
	}
	if p.AllowsAuditExport(Region("")) {
		t.Fatalf("AllowsAuditExport(empty): want false")
	}
}

func TestViolationKind_String(t *testing.T) {
	t.Parallel()
	cases := []struct {
		k    ViolationKind
		want string
	}{
		{ViolationRegistration, "VIOLATION_REGISTRATION"},
		{ViolationConnect, "VIOLATION_CONNECT"},
		{ViolationAuditExport, "VIOLATION_AUDIT_EXPORT"},
		{ViolationRequest, "VIOLATION_REQUEST"},
		{ViolationKeyReplication, "VIOLATION_KEY_REPLICATION"},
		{ViolationUnspecified, "UNKNOWN"},
		{ViolationKind(999), "UNKNOWN"},
		{ViolationKind(-1), "UNKNOWN"},
	}
	for _, c := range cases {
		t.Run(c.want, func(t *testing.T) {
			if got := c.k.String(); got != c.want {
				t.Fatalf("ViolationKind(%d).String() = %q want %q", int(c.k), got, c.want)
			}
		})
	}
}

func TestRedirectHint_IsZero(t *testing.T) {
	t.Parallel()
	if !(RedirectHint{}).IsZero() {
		t.Fatalf("RedirectHint{}.IsZero(): want true")
	}
	hint := RedirectHint{Region: mustRegion(t, "us-east-1")}
	if hint.IsZero() {
		t.Fatalf("non-empty RedirectHint.IsZero(): want false")
	}
}

func TestDecision_Allow(t *testing.T) {
	t.Parallel()
	region := mustRegion(t, "us-east-1")
	d := Allow("tenant-a", region)
	if !d.Allowed {
		t.Fatalf("Allow(): Allowed = false")
	}
	if d.Kind != ViolationUnspecified {
		t.Fatalf("Allow(): Kind = %v want ViolationUnspecified", d.Kind)
	}
	if d.Reason != "" {
		t.Fatalf("Allow(): Reason = %q want empty", d.Reason)
	}
	if !d.Hint.IsZero() {
		t.Fatalf("Allow(): Hint not zero")
	}
	if d.Tenant != "tenant-a" {
		t.Fatalf("Allow(): Tenant = %q want tenant-a", d.Tenant)
	}
	if d.Region != region {
		t.Fatalf("Allow(): Region = %q want %q", d.Region, region)
	}
	if err := d.Err(); err != nil {
		t.Fatalf("Allow().Err(): %v", err)
	}
}

func TestDecision_Deny(t *testing.T) {
	t.Parallel()
	region := mustRegion(t, "ap-south-1")
	hintRegion := mustRegion(t, "us-east-1")
	d := Deny("tenant-a", region, ViolationRequest,
		"request landed outside allowed regions",
		RedirectHint{Region: hintRegion})

	if d.Allowed {
		t.Fatalf("Deny(): Allowed = true")
	}
	if d.Kind != ViolationRequest {
		t.Fatalf("Deny(): Kind = %v want ViolationRequest", d.Kind)
	}
	if d.Reason != "request landed outside allowed regions" {
		t.Fatalf("Deny(): Reason = %q", d.Reason)
	}
	if d.Hint.Region != hintRegion {
		t.Fatalf("Deny(): Hint.Region = %q want %q", d.Hint.Region, hintRegion)
	}
	if d.Tenant != "tenant-a" {
		t.Fatalf("Deny(): Tenant = %q", d.Tenant)
	}
	if d.Region != region {
		t.Fatalf("Deny(): Region = %q want %q", d.Region, region)
	}

	err := d.Err()
	if err == nil {
		t.Fatalf("Deny().Err(): want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Deny().Err(): want *core.Error, got %T", err)
	}
	if ce.Code != core.RESIDENCY_VIOLATION {
		t.Fatalf("Deny().Err(): code = %v want RESIDENCY_VIOLATION", ce.Code)
	}
	if !strings.Contains(ce.Error(), d.Reason) {
		t.Fatalf("Deny().Err(): error %q does not contain reason %q", ce.Error(), d.Reason)
	}
	hasRedirect := false
	for _, k := range ce.FieldKeys {
		if k == "redirect_region" {
			hasRedirect = true
			break
		}
	}
	if !hasRedirect {
		t.Fatalf("Deny().Err(): FieldKeys missing redirect_region: %v", ce.FieldKeys)
	}
	if strings.Contains(ce.Error(), hintRegion.String()) {
		t.Fatalf("Deny().Err(): leaks redirect region value %q", hintRegion.String())
	}
}

func TestDecision_Deny_ZeroHint(t *testing.T) {
	t.Parallel()
	region := mustRegion(t, "ap-south-1")
	d := Deny("tenant-a", region, ViolationConnect,
		"connect target outside allowed regions",
		RedirectHint{})
	if d.Allowed {
		t.Fatalf("Deny(): Allowed = true")
	}
	err := d.Err()
	if err == nil {
		t.Fatalf("Deny().Err(): want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Deny().Err(): want *core.Error, got %T", err)
	}
	hasRedirect := false
	for _, k := range ce.FieldKeys {
		if k == "redirect_region" {
			hasRedirect = true
			break
		}
	}
	if !hasRedirect {
		t.Fatalf("Deny().Err(): FieldKeys missing redirect_region: %v", ce.FieldKeys)
	}
}

func TestDecision_ZeroValue_ErrIsNotNil(t *testing.T) {
	t.Parallel()
	var d Decision
	if err := d.Err(); err == nil {
		t.Fatalf("zero Decision.Err(): want error")
	}
}

func TestDecision_AllowedTrue_ErrNil(t *testing.T) {
	t.Parallel()
	d := Decision{Allowed: true, Tenant: "tenant-a"}
	if err := d.Err(); err != nil {
		t.Fatalf("Decision{Allowed:true}.Err(): %v", err)
	}
}

func TestTypes_NoUnsafeFields(t *testing.T) {
	t.Parallel()
	types := []reflect.Type{
		reflect.TypeOf(ResidencyPolicy{}),
		reflect.TypeOf(Decision{}),
		reflect.TypeOf(RedirectHint{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if !f.IsExported() {
				continue
			}
			switch {
			case f.Type.Kind() == reflect.Interface:
				t.Errorf("%s.%s: interface field allows arbitrary value leak", typ.Name(), f.Name)
			case f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8:
				t.Errorf("%s.%s: []byte field allows raw payload leak", typ.Name(), f.Name)
			case f.Type.Kind() == reflect.Map && f.Type.Elem().Kind() == reflect.Interface:
				t.Errorf("%s.%s: map[?]any field allows arbitrary value leak", typ.Name(), f.Name)
			}
		}
	}
}
