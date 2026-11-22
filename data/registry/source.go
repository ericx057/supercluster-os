package registry

import (
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type AuditLevel int

const (
	AuditLevelUnspecified AuditLevel = iota
	AuditLevelStandard
	AuditLevelDetailed
)

func (a AuditLevel) String() string {
	switch a {
	case AuditLevelStandard:
		return "standard"
	case AuditLevelDetailed:
		return "detailed"
	default:
		return "unspecified"
	}
}

type Sensitivity int

const (
	SensitivityUnspecified Sensitivity = iota
	SensitivityPublic
	SensitivityInternal
	SensitivityRestricted
)

func (s Sensitivity) String() string {
	switch s {
	case SensitivityPublic:
		return "public"
	case SensitivityInternal:
		return "internal"
	case SensitivityRestricted:
		return "restricted"
	default:
		return "unspecified"
	}
}

type State int

const (
	StateUnspecified State = iota
	StateActive
	StateDisabled
	StateRemoved
)

func (s State) String() string {
	switch s {
	case StateActive:
		return "active"
	case StateDisabled:
		return "disabled"
	case StateRemoved:
		return "removed"
	default:
		return "unspecified"
	}
}

type PoolConfig struct {
	MaxConnections int `yaml:"max_connections"`
	IdleTimeoutSec int `yaml:"idle_timeout_sec"`
}

type Source struct {
	ID          string         `yaml:"id"`
	Tenant      string         `yaml:"tenant"`
	DisplayName string         `yaml:"display_name"`
	AdapterID   core.AdapterID `yaml:"adapter_id"`
	Endpoint    string         `yaml:"endpoint"`
	SecretRef   string         `yaml:"secret_ref"`
	// Options hold scalar metadata only, never row values or secrets.
	Options              map[string]string `yaml:"options,omitempty"`
	PoolConfig           PoolConfig        `yaml:"pool_config"`
	AuditLevel           AuditLevel        `yaml:"audit_level"`
	Sensitivity          Sensitivity       `yaml:"sensitivity"`
	Owner                string            `yaml:"owner"`
	Region               string            `yaml:"region"`
	AllowedRegions       []string          `yaml:"allowed_regions,omitempty"`
	State                State             `yaml:"-"`
	CreatedAt            time.Time         `yaml:"-"`
	UpdatedAt            time.Time         `yaml:"-"`
	DisabledAt           time.Time         `yaml:"-"`
	PinnedAdapterVersion string            `yaml:"-"`
}

func (s Source) Validate() error {
	if strings.TrimSpace(s.ID) == "" {
		return core.New(core.INVALID_QUERY, "source: id required")
	}
	if strings.TrimSpace(s.Tenant) == "" {
		return core.New(core.INVALID_QUERY, "source: tenant required")
	}
	if strings.TrimSpace(string(s.AdapterID)) == "" {
		return core.New(core.INVALID_QUERY, "source: adapter_id required")
	}
	return nil
}
