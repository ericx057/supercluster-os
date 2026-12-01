package policy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// MaxPatternLength caps tables_match regex length; longer patterns fail at parse.
const MaxPatternLength = 256

// SupportedSchemaVersion is the only accepted version; there is no forward migration.
const SupportedSchemaVersion = 1

// ruleIDHashBytes: shorter truncations collide too often for an immutable decision log.
const ruleIDHashBytes = 16

type Policy struct {
	SchemaVersion int                    `yaml:"schema_version"`
	Agents        map[string]AgentPolicy `yaml:"agents"`
	Defaults      *AgentPolicy           `yaml:"defaults,omitempty"`
	Aliases       map[string]string      `yaml:"aliases,omitempty"`
	// Channels lists the transports this bundle enables; only the gateway's MCP opt-in reads it.
	Channels []string `yaml:"channels,omitempty"`
}

var KnownChannels = []string{"sdk", "mcp"}

func ValidateChannels(channels []string) error {
	seen := make(map[string]bool, len(channels))
	for _, c := range channels {
		if !slices.Contains(KnownChannels, c) {
			return fmt.Errorf("channel %q is not one of %v", c, KnownChannels)
		}
		if seen[c] {
			return fmt.Errorf("channel %q is listed twice", c)
		}
		seen[c] = true
	}
	return nil
}

// Role-level fields apply to every operation unless overridden by a rule.
type AgentPolicy struct {
	Description   string                  `yaml:"description,omitempty"`
	Sources       map[string]SourcePolicy `yaml:"sources,omitempty"`
	Deny          []DenyRule              `yaml:"deny,omitempty"`
	RateLimits    *RateLimits             `yaml:"rate_limits,omitempty"`
	CostCaps      *CostCaps               `yaml:"cost_caps,omitempty"`
	Audit         *AuditConfig            `yaml:"audit,omitempty"`
	Notifications *NotificationConfig     `yaml:"notifications,omitempty"`
	Aggregation   *AggregationConfig      `yaml:"aggregation,omitempty"`
}

type SourcePolicy struct {
	Operations []OperationRule `yaml:"operations"`
}

type OperationRule struct {
	// ID is assigned by AssignRuleIDs; the parser leaves it empty.
	ID RuleID `yaml:"-"`

	Verb          Verb     `yaml:"verb"`
	Schema        string   `yaml:"schema,omitempty"`
	Tables        []string `yaml:"-"` // populated by UnmarshalYAML from the polymorphic tables node
	TablesMatch   string   `yaml:"tables_match,omitempty"`
	TablesExclude []string `yaml:"tables_exclude,omitempty"`
	// Wildcard is derived from `tables: "*"`; set Tables instead.
	Wildcard bool `yaml:"-"`

	Columns          *ColumnScope `yaml:"columns,omitempty"`
	FiltersRequired  []string     `yaml:"filters_required,omitempty"`
	Constraints      []string     `yaml:"constraints,omitempty"`
	ApprovalRequired []string     `yaml:"approval_required,omitempty"`
	AuditRequired    bool         `yaml:"audit_required,omitempty"`
	RedactResponse   []string     `yaml:"redact_response,omitempty"`
	RowFilter        string       `yaml:"row_filter,omitempty"`
	CostCaps         *CostCaps    `yaml:"cost_caps,omitempty"`

	// GrantID marks a break-glass grant rule. It must be serialised: merged policies
	// are re-parsed from YAML, and a dropped field would widen nothing.
	GrantID string `yaml:"grant_id,omitempty"`
	// GrantExpiresAt is mandatory with GrantID. Expiry drops the rule from the match
	// set; a CEL constraint would accumulate and deny the role's ordinary reads.
	GrantExpiresAt time.Time `yaml:"grant_expires_at,omitempty"`
	// GrantAgentID narrows a grant to one caller (empty: the whole role). Enforced by
	// the match filter, never CEL, for the same reason as GrantExpiresAt.
	GrantAgentID string `yaml:"grant_agent_id,omitempty"`

	tablesRegex *regexp.Regexp `yaml:"-"`
}

// TablesPattern returns nil for wildcard or explicit tables. The regex is shared; treat it as read-only.
func (r OperationRule) TablesPattern() *regexp.Regexp { return r.tablesRegex }

// Exclude wins on conflict.
type ColumnScope struct {
	Include []string `yaml:"include,omitempty"`
	Exclude []string `yaml:"exclude,omitempty"`
}

// Reason is audit-only; agents see only the coarse code.
type DenyRule struct {
	Source string `yaml:"source"`
	Reason string `yaml:"reason,omitempty"`
}

// Zero means unlimited.
type RateLimits struct {
	ReadsPerMin  int   `yaml:"reads_per_min,omitempty"`
	WritesPerMin int   `yaml:"writes_per_min,omitempty"`
	BytesPerMin  int64 `yaml:"bytes_per_min,omitempty"`
}

type CostCaps struct {
	BigQueryBytesPerDay    int64   `yaml:"bigquery_bytes_per_day,omitempty"`
	SnowflakeCreditsPerDay float64 `yaml:"snowflake_credits_per_day,omitempty"`
}

type AuditLevel string

const (
	AuditLevelFull     AuditLevel = "full"
	AuditLevelMetadata AuditLevel = "metadata"
	AuditLevelNone     AuditLevel = "none"
)

// A Decision record is always emitted; Level only controls how much request body is captured.
type AuditConfig struct {
	Level AuditLevel `yaml:"level,omitempty"`
}

type NotificationConfig struct {
	OnDeny             string `yaml:"on_deny,omitempty"`
	OnApprovalRequired string `yaml:"on_approval_required,omitempty"`
}

// RE2 already rejects backreferences; this check gives a precise error.
var backreferenceRegex = regexp.MustCompile(`\\[1-9]`)

// rawOpRule takes tables as a yaml.Node to accept "*" or a list.
type rawOpRule struct {
	Verb             string       `yaml:"verb"`
	Schema           string       `yaml:"schema,omitempty"`
	Tables           yaml.Node    `yaml:"tables,omitempty"`
	TablesMatch      string       `yaml:"tables_match,omitempty"`
	TablesExclude    []string     `yaml:"tables_exclude,omitempty"`
	Columns          *ColumnScope `yaml:"columns,omitempty"`
	FiltersRequired  []string     `yaml:"filters_required,omitempty"`
	Constraints      []string     `yaml:"constraints,omitempty"`
	ApprovalRequired []string     `yaml:"approval_required,omitempty"`
	AuditRequired    *bool        `yaml:"audit_required,omitempty"`
	RedactResponse   []string     `yaml:"redact_response,omitempty"`
	RowFilter        string       `yaml:"row_filter,omitempty"`
	CostCaps         *CostCaps    `yaml:"cost_caps,omitempty"`
	// Keep in lockstep with OperationRule's grant fields.
	GrantID        string    `yaml:"grant_id,omitempty"`
	GrantExpiresAt time.Time `yaml:"grant_expires_at,omitempty"`
	GrantAgentID   string    `yaml:"grant_agent_id,omitempty"`
}

func (r *OperationRule) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("operation rule must be a mapping (line %d)", value.Line)
	}
	// yaml.v3 does not propagate KnownFields into Node.Decode, so re-decode strictly
	// or a typo like "tbles_match:" would silently widen scope.
	buf, err := yaml.Marshal(value)
	if err != nil {
		return fmt.Errorf("marshal operation rule for strict decode (line %d): %w", value.Line, err)
	}
	strict := yaml.NewDecoder(bytes.NewReader(buf))
	strict.KnownFields(true)
	var raw rawOpRule
	if err := strict.Decode(&raw); err != nil {
		return fmt.Errorf("operation rule (line %d): %w", value.Line, err)
	}

	verb := Verb(raw.Verb)
	if !verb.Valid() {
		return fmt.Errorf("unknown verb %q at line %d (allowed: read, write, delete, introspect, subscribe, saga_step, aggregate)", raw.Verb, value.Line)
	}
	r.Verb = verb

	r.Schema = raw.Schema
	r.TablesMatch = raw.TablesMatch
	r.TablesExclude = raw.TablesExclude
	r.Columns = raw.Columns
	r.FiltersRequired = raw.FiltersRequired
	r.Constraints = raw.Constraints
	r.ApprovalRequired = raw.ApprovalRequired
	r.RedactResponse = raw.RedactResponse
	r.RowFilter = raw.RowFilter
	r.CostCaps = raw.CostCaps
	r.GrantID = raw.GrantID
	r.GrantExpiresAt = raw.GrantExpiresAt
	r.GrantAgentID = raw.GrantAgentID
	if raw.AuditRequired != nil {
		r.AuditRequired = *raw.AuditRequired
	}

	// A grant rule without an expiry is a permanent elevation; refuse it here so
	// every Policy source enforces it.
	hasGrantID, hasGrantExpiry := r.GrantID != "", !r.GrantExpiresAt.IsZero()
	if hasGrantID != hasGrantExpiry {
		return fmt.Errorf("grant_id and grant_expires_at must be set together (line %d): "+
			"a grant rule with no expiry never lapses", value.Line)
	}
	if r.GrantAgentID != "" && r.GrantID == "" {
		return fmt.Errorf("grant_agent_id requires grant_id and grant_expires_at (line %d)", value.Line)
	}

	tablesPresent := raw.Tables.Kind != 0
	if tablesPresent {
		switch raw.Tables.Kind {
		case yaml.ScalarNode:
			if raw.Tables.Value != "*" {
				return fmt.Errorf("tables scalar must be \"*\" (got %q at line %d)", raw.Tables.Value, raw.Tables.Line)
			}
			r.Wildcard = true
		case yaml.SequenceNode:
			var list []string
			if err := raw.Tables.Decode(&list); err != nil {
				return fmt.Errorf("decode tables list (line %d): %w", raw.Tables.Line, err)
			}
			r.Tables = list
		default:
			return fmt.Errorf("tables must be \"*\" or a list (line %d)", raw.Tables.Line)
		}
	}

	if r.TablesMatch != "" {
		if len(r.TablesMatch) > MaxPatternLength {
			return fmt.Errorf("tables_match length %d exceeds cap of %d at line %d", len(r.TablesMatch), MaxPatternLength, value.Line)
		}
		if backreferenceRegex.MatchString(r.TablesMatch) {
			return fmt.Errorf("tables_match contains backreferences which are not allowed (line %d)", value.Line)
		}
		rx, err := regexp.Compile(r.TablesMatch)
		if err != nil {
			return fmt.Errorf("tables_match invalid regex at line %d: %w", value.Line, err)
		}
		r.tablesRegex = rx
	}

	return nil
}

// Parse merges role-level defaults into every agent. Call AssignRuleIDs before publication.
func Parse(raw []byte) (Policy, error) {
	var p Policy
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&p); err != nil {
		return Policy{}, fmt.Errorf("parse policy: %w", err)
	}

	if p.SchemaVersion == 0 {
		return Policy{}, errors.New("parse policy: schema_version is required")
	}
	if p.SchemaVersion != SupportedSchemaVersion {
		return Policy{}, fmt.Errorf("parse policy: schema_version %d is not supported (this binary supports %d)", p.SchemaVersion, SupportedSchemaVersion)
	}
	if err := ValidateChannels(p.Channels); err != nil {
		return Policy{}, fmt.Errorf("parse policy: %w", err)
	}

	for name, ap := range p.Agents {
		if err := ValidateAggregation(ap.Aggregation); err != nil {
			return Policy{}, fmt.Errorf("parse policy: agent %q: %w", name, err)
		}
	}
	if p.Defaults != nil {
		if err := ValidateAggregation(p.Defaults.Aggregation); err != nil {
			return Policy{}, fmt.Errorf("parse policy: defaults: %w", err)
		}
		merged := make(map[string]AgentPolicy, len(p.Agents))
		for name, ap := range p.Agents {
			merged[name] = mergeDefaults(ap, *p.Defaults)
		}
		p.Agents = merged
	}

	return p, nil
}

// mergeDefaults fills only unset fields and uses new pointers so the result never
// aliases the defaults block.
func mergeDefaults(ap AgentPolicy, defaults AgentPolicy) AgentPolicy {
	if ap.Audit == nil && defaults.Audit != nil {
		cp := *defaults.Audit
		ap.Audit = &cp
	}
	if ap.RateLimits == nil && defaults.RateLimits != nil {
		cp := *defaults.RateLimits
		ap.RateLimits = &cp
	}
	if ap.CostCaps == nil && defaults.CostCaps != nil {
		cp := *defaults.CostCaps
		ap.CostCaps = &cp
	}
	if ap.Notifications == nil && defaults.Notifications != nil {
		cp := *defaults.Notifications
		ap.Notifications = &cp
	}
	if ap.Aggregation == nil && defaults.Aggregation != nil {
		cp := *defaults.Aggregation
		ap.Aggregation = &cp
	}
	return ap
}

// AssignRuleIDs returns a new Policy with content-derived, order-independent rule IDs.
func (p Policy) AssignRuleIDs() Policy {
	agents := make(map[string]AgentPolicy, len(p.Agents))
	for agentName, ap := range p.Agents {
		sources := make(map[string]SourcePolicy, len(ap.Sources))
		for srcName, sp := range ap.Sources {
			ops := make([]OperationRule, len(sp.Operations))
			for i, op := range sp.Operations {
				op.ID = computeRuleID(agentName, srcName, op)
				ops[i] = op
			}
			sources[srcName] = SourcePolicy{Operations: ops}
		}
		ap.Sources = sources
		agents[agentName] = ap
	}
	p.Agents = agents
	return p
}

func computeRuleID(agent, source string, op OperationRule) RuleID {
	var sb strings.Builder

	sb.WriteString("verb=")
	sb.WriteString(string(op.Verb))

	sb.WriteString("|schema=")
	sb.WriteString(op.Schema)

	sb.WriteString("|wildcard=")
	sb.WriteString(strconv.FormatBool(op.Wildcard))

	sb.WriteString("|tables=")
	sb.WriteString(sortedJoin(op.Tables))

	sb.WriteString("|tables_match=")
	sb.WriteString(op.TablesMatch)

	sb.WriteString("|tables_exclude=")
	sb.WriteString(sortedJoin(op.TablesExclude))

	sb.WriteString("|cols_include=")
	if op.Columns != nil {
		sb.WriteString(sortedJoin(op.Columns.Include))
	}

	sb.WriteString("|cols_exclude=")
	if op.Columns != nil {
		sb.WriteString(sortedJoin(op.Columns.Exclude))
	}

	sb.WriteString("|filters_required=")
	sb.WriteString(sortedJoin(op.FiltersRequired))

	sb.WriteString("|constraints=")
	sb.WriteString(sortedJoin(op.Constraints))

	sb.WriteString("|approval_required=")
	sb.WriteString(sortedJoin(op.ApprovalRequired))

	sb.WriteString("|row_filter=")
	sb.WriteString(op.RowFilter)

	sb.WriteString("|redact_response=")
	sb.WriteString(sortedJoin(op.RedactResponse))

	sb.WriteString("|audit_required=")
	sb.WriteString(strconv.FormatBool(op.AuditRequired))

	sb.WriteString("|cost_caps=")
	if op.CostCaps != nil {
		sb.WriteString(strconv.FormatInt(op.CostCaps.BigQueryBytesPerDay, 10))
		sb.WriteString(",")
		sb.WriteString(strconv.FormatFloat(op.CostCaps.SnowflakeCreditsPerDay, 'f', -1, 64))
	}

	// Appended only for grant rules: a grant must not dedupe against an identical rule,
	// and ordinary rule IDs must stay stable.
	if op.GrantID != "" {
		sb.WriteString("|grant_id=")
		sb.WriteString(op.GrantID)
		sb.WriteString("|grant_expires_at=")
		sb.WriteString(op.GrantExpiresAt.UTC().Format(time.RFC3339Nano))
		sb.WriteString("|grant_agent_id=")
		sb.WriteString(op.GrantAgentID)
	}

	sum := sha256.Sum256([]byte(sb.String()))
	return RuleID(fmt.Sprintf("rule_%s_%s_%s_%s", agent, source, op.Verb, hex.EncodeToString(sum[:ruleIDHashBytes])))
}

// sortedJoin is length-prefixed so values containing the delimiter cannot collide.
func sortedJoin(in []string) string {
	if len(in) == 0 {
		return ""
	}
	cp := append([]string(nil), in...)
	sort.Strings(cp)
	parts := make([]string, len(cp))
	for i, s := range cp {
		parts[i] = strconv.Itoa(len(s)) + ":" + s
	}
	return strings.Join(parts, ",")
}

// wireOpRuleOut must stay in lockstep with rawOpRule so marshalled rules round-trip through Parse.
type wireOpRuleOut struct {
	Verb             string       `yaml:"verb"`
	Schema           string       `yaml:"schema,omitempty"`
	Tables           any          `yaml:"tables,omitempty"`
	TablesMatch      string       `yaml:"tables_match,omitempty"`
	TablesExclude    []string     `yaml:"tables_exclude,omitempty"`
	Columns          *ColumnScope `yaml:"columns,omitempty"`
	FiltersRequired  []string     `yaml:"filters_required,omitempty"`
	Constraints      []string     `yaml:"constraints,omitempty"`
	ApprovalRequired []string     `yaml:"approval_required,omitempty"`
	AuditRequired    bool         `yaml:"audit_required,omitempty"`
	RedactResponse   []string     `yaml:"redact_response,omitempty"`
	RowFilter        string       `yaml:"row_filter,omitempty"`
	CostCaps         *CostCaps    `yaml:"cost_caps,omitempty"`
	// Keep in lockstep with OperationRule's grant fields.
	GrantID        string    `yaml:"grant_id,omitempty"`
	GrantExpiresAt time.Time `yaml:"grant_expires_at,omitempty"`
	GrantAgentID   string    `yaml:"grant_agent_id,omitempty"`
}

func (r OperationRule) MarshalYAML() (any, error) {
	out := wireOpRuleOut{
		Verb:             string(r.Verb),
		Schema:           r.Schema,
		TablesMatch:      r.TablesMatch,
		TablesExclude:    r.TablesExclude,
		Columns:          r.Columns,
		FiltersRequired:  r.FiltersRequired,
		Constraints:      r.Constraints,
		ApprovalRequired: r.ApprovalRequired,
		AuditRequired:    r.AuditRequired,
		RedactResponse:   r.RedactResponse,
		RowFilter:        r.RowFilter,
		CostCaps:         r.CostCaps,
		GrantID:          r.GrantID,
		GrantExpiresAt:   r.GrantExpiresAt,
		GrantAgentID:     r.GrantAgentID,
	}
	switch {
	case r.Wildcard:
		out.Tables = "*"
	case len(r.Tables) > 0:
		out.Tables = r.Tables
	}
	return out, nil
}
