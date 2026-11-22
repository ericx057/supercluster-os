package residency

import (
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Build values via NewRegion, which enforces the [a-z0-9-]+ shape.
type Region string

// Errors name the field but never echo the value.
func NewRegion(s string) (Region, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return "", core.New(core.INVALID_QUERY, "region: empty value")
	}
	lower := strings.ToLower(trimmed)
	for _, r := range lower {
		if !isRegionRune(r) {
			return "", core.New(core.INVALID_QUERY, "region: contains disallowed character")
		}
	}
	return Region(lower), nil
}

func (r Region) String() string { return string(r) }

func (r Region) Validate() error {
	if r == "" {
		return core.New(core.INVALID_QUERY, "region: empty value")
	}
	for _, c := range string(r) {
		if !isRegionRune(c) {
			return core.New(core.INVALID_QUERY, "region: contains disallowed character")
		}
	}
	return nil
}

func isRegionRune(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z':
		return true
	case r >= '0' && r <= '9':
		return true
	case r == '-':
		return true
	default:
		return false
	}
}

// AllowedRegions must contain Primary. AuditExportRegions outside AllowedRegions are
// audit-only. With ReplicationOptIn false the KeyRing refuses every replica.
type ResidencyPolicy struct {
	Tenant  string `json:"tenant"`
	Primary Region `json:"primary"`
	// Must contain Primary and no duplicates.
	AllowedRegions     []Region `json:"allowed_regions"`
	AuditExportRegions []Region `json:"audit_export_regions,omitempty"`
	ReplicationOptIn   bool     `json:"replication_opt_in"`
}

// The error names the offending field but never echoes a value.
func (p ResidencyPolicy) Validate() error {
	if strings.TrimSpace(p.Tenant) == "" {
		return core.New(core.INVALID_QUERY, "residency policy: tenant is required")
	}
	if p.Primary == "" {
		return core.New(core.INVALID_QUERY, "residency policy: primary is required")
	}
	if err := p.Primary.Validate(); err != nil {
		return core.New(core.INVALID_QUERY, "residency policy: primary is invalid")
	}
	if len(p.AllowedRegions) == 0 {
		return core.New(core.INVALID_QUERY, "residency policy: allowed_regions is required")
	}
	seen := make(map[Region]struct{}, len(p.AllowedRegions))
	primaryPresent := false
	for _, r := range p.AllowedRegions {
		if err := r.Validate(); err != nil {
			return core.New(core.INVALID_QUERY, "residency policy: allowed_regions entry is invalid")
		}
		if _, dup := seen[r]; dup {
			return core.New(core.INVALID_QUERY, "residency policy: allowed_regions contains duplicate")
		}
		seen[r] = struct{}{}
		if r == p.Primary {
			primaryPresent = true
		}
	}
	if !primaryPresent {
		return core.New(core.INVALID_QUERY, "residency policy: primary must be in allowed_regions")
	}
	if len(p.AuditExportRegions) > 0 {
		auditSeen := make(map[Region]struct{}, len(p.AuditExportRegions))
		for _, r := range p.AuditExportRegions {
			if err := r.Validate(); err != nil {
				return core.New(core.INVALID_QUERY, "residency policy: audit_export_regions entry is invalid")
			}
			if _, dup := auditSeen[r]; dup {
				return core.New(core.INVALID_QUERY, "residency policy: audit_export_regions contains duplicate")
			}
			auditSeen[r] = struct{}{}
		}
	}
	return nil
}

func (p ResidencyPolicy) Clone() ResidencyPolicy {
	out := ResidencyPolicy{
		Tenant:           p.Tenant,
		Primary:          p.Primary,
		ReplicationOptIn: p.ReplicationOptIn,
	}
	if p.AllowedRegions != nil {
		out.AllowedRegions = make([]Region, len(p.AllowedRegions))
		copy(out.AllowedRegions, p.AllowedRegions)
	}
	if p.AuditExportRegions != nil {
		out.AuditExportRegions = make([]Region, len(p.AuditExportRegions))
		copy(out.AuditExportRegions, p.AuditExportRegions)
	}
	return out
}

// The empty Region is never allowed.
func (p ResidencyPolicy) Allows(r Region) bool {
	if r == "" {
		return false
	}
	for _, allowed := range p.AllowedRegions {
		if allowed == r {
			return true
		}
	}
	return false
}

func (p ResidencyPolicy) AllowsAuditExport(r Region) bool {
	if r == "" {
		return false
	}
	if p.Allows(r) {
		return true
	}
	for _, audit := range p.AuditExportRegions {
		if audit == r {
			return true
		}
	}
	return false
}

// The zero value is ViolationUnspecified so a missing assignment is caught at the audit boundary.
type ViolationKind int

// Wire-stable: String is the label persisted in audit events.
const (
	// ViolationUnspecified is the zero value. Surfaces as "UNKNOWN".
	ViolationUnspecified ViolationKind = iota
	ViolationRegistration
	ViolationConnect
	ViolationAuditExport
	ViolationRequest
	ViolationKeyReplication
)

func (k ViolationKind) String() string {
	switch k {
	case ViolationRegistration:
		return "VIOLATION_REGISTRATION"
	case ViolationConnect:
		return "VIOLATION_CONNECT"
	case ViolationAuditExport:
		return "VIOLATION_AUDIT_EXPORT"
	case ViolationRequest:
		return "VIOLATION_REQUEST"
	case ViolationKeyReplication:
		return "VIOLATION_KEY_REPLICATION"
	default:
		return "UNKNOWN"
	}
}

// Tiny so it can go back to clients without leaking other policy detail.
type RedirectHint struct {
	// Empty when no hint can be offered.
	Region Region `json:"region,omitempty"`
}

func (h RedirectHint) IsZero() bool { return h.Region == "" }

// Kind, Reason and Hint are set only when Allowed is false.
type Decision struct {
	Allowed bool          `json:"allowed"`
	Kind    ViolationKind `json:"kind"`
	// Must not contain row values or secrets.
	Reason string       `json:"reason,omitempty"`
	Hint   RedirectHint `json:"hint,omitempty"`
	Tenant string       `json:"tenant"`
	Region Region       `json:"region"`
}

func Allow(tenant string, region Region) Decision {
	return Decision{
		Allowed: true,
		Tenant:  tenant,
		Region:  region,
	}
}

// reason must be a static identifier or pre-sanitised string, never a row value.
func Deny(tenant string, region Region, kind ViolationKind, reason string, hint RedirectHint) Decision {
	return Decision{
		Allowed: false,
		Kind:    kind,
		Reason:  reason,
		Hint:    hint,
		Tenant:  tenant,
		Region:  region,
	}
}

// The redirect region rides FieldKeys and is never echoed in the message.
func (d Decision) Err() error {
	if d.Allowed {
		return nil
	}
	return &core.Error{
		Code:      core.RESIDENCY_VIOLATION,
		Message:   d.Reason,
		FieldKeys: []string{"redirect_region"},
	}
}
