package policy

import (
	"errors"
	"time"
)

// ResolutionUnspecified is never a valid resolution.
type ResolutionKind int

// Never persist the integer: durable encodings use String and ParseResolutionKind.
const (
	ResolutionUnspecified ResolutionKind = iota
	ResolutionGrant
	ResolutionGrantScoped
	ResolutionGrantMonitored
	ResolutionDeny
)

// ResolutionUnspecified is deliberately absent: no record may state the absence of a decision.
var resolutionKindNames = map[ResolutionKind]string{
	ResolutionGrant:          "GRANT",
	ResolutionGrantScoped:    "GRANT_SCOPED",
	ResolutionGrantMonitored: "GRANT_MONITORED",
	ResolutionDeny:           "DENY",
}

func (k ResolutionKind) String() string {
	if name, ok := resolutionKindNames[k]; ok {
		return name
	}
	return "UNSPECIFIED"
}

// ParseResolutionKind returns ok=false for "UNSPECIFIED" too; decoders must treat
// that as an error.
func ParseResolutionKind(name string) (ResolutionKind, bool) {
	for k, n := range resolutionKindNames {
		if n == name {
			return k, true
		}
	}
	return ResolutionUnspecified, false
}

func (k ResolutionKind) Grant() bool {
	switch k {
	case ResolutionGrant, ResolutionGrantScoped, ResolutionGrantMonitored:
		return true
	default:
		return false
	}
}

// Resolution is a record, not enforcement: ScopedColumns does not narrow a read and
// MonitorTag registers with no detector.
type Resolution struct {
	Kind          ResolutionKind
	ScopedColumns []string
	// Zero means no time box; never set on a deny.
	ExpiresAt  time.Time
	MonitorTag string
	// Only an operator sets Generalizable.
	Generalizable bool
	PrecedentID   string
	// RedirectTable is advisory; nothing may treat it as a grant.
	RedirectTable string
	Comment       string
}

var ErrInvalidResolution = errors.New("policy: invalid resolution")

// Valid rejects fields set on the wrong Kind and any Kind outside resolutionKindNames.
func (r Resolution) Valid() error {
	if _, ok := resolutionKindNames[r.Kind]; !ok {
		return ErrInvalidResolution
	}
	if (r.Kind == ResolutionGrantScoped) != (len(r.ScopedColumns) > 0) {
		return ErrInvalidResolution
	}
	if (r.Kind == ResolutionGrantMonitored) != (r.MonitorTag != "") {
		return ErrInvalidResolution
	}
	if r.Kind != ResolutionDeny && r.RedirectTable != "" {
		return ErrInvalidResolution
	}
	if r.Kind == ResolutionDeny && !r.ExpiresAt.IsZero() {
		return ErrInvalidResolution
	}
	return nil
}

func (r Resolution) Outcome() Outcome {
	switch {
	case r.Kind.Grant():
		return OutcomeAllow
	case r.Kind == ResolutionDeny:
		return OutcomeDeny
	default:
		return OutcomeApprovalRequired
	}
}

func (r Resolution) Clone() Resolution {
	r.ScopedColumns = append([]string(nil), r.ScopedColumns...)
	return r
}
