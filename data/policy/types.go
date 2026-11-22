package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Verb strings outside the constants are rejected at parse time.
type Verb string

const (
	VerbRead       Verb = "read"
	VerbWrite      Verb = "write"
	VerbDelete     Verb = "delete"
	VerbIntrospect Verb = "introspect"
	VerbSubscribe  Verb = "subscribe"
	VerbSagaStep   Verb = "saga_step"
	// VerbAggregate computes governed groups over rows a read would return; read does not imply it.
	VerbAggregate Verb = "aggregate"
)

func (v Verb) Valid() bool {
	switch v {
	case VerbRead, VerbWrite, VerbDelete, VerbIntrospect, VerbSubscribe, VerbSagaStep, VerbAggregate:
		return true
	default:
		return false
	}
}

// OutcomeUnspecified marks an uninitialised Decision and is never returned to a caller.
type Outcome int

const (
	OutcomeUnspecified Outcome = iota
	OutcomeAllow
	OutcomeAllowWithRedaction
	OutcomeDeny
	OutcomeRateLimited
	OutcomeApprovalRequired
)

func (o Outcome) String() string {
	switch o {
	case OutcomeAllow:
		return "ALLOW"
	case OutcomeAllowWithRedaction:
		return "ALLOW_WITH_REDACTION"
	case OutcomeDeny:
		return "DENY"
	case OutcomeRateLimited:
		return "RATE_LIMITED"
	case OutcomeApprovalRequired:
		return "APPROVAL_REQUIRED"
	default:
		return "UNSPECIFIED"
	}
}

// DenyReason is the coarse, agent-visible code; rule IDs and row filters stay in the audit chain.
type DenyReason string

const (
	ReasonTenantDeny            DenyReason = "TENANT_DENY"
	ReasonRoleDeny              DenyReason = "ROLE_DENY"
	ReasonOutOfScope            DenyReason = "OUT_OF_SCOPE"
	ReasonConstraintViolation   DenyReason = "CONSTRAINT_VIOLATION"
	ReasonMissingRequiredFilter DenyReason = "MISSING_REQUIRED_FILTER"
	ReasonCostCapExceeded       DenyReason = "COST_CAP_EXCEEDED"
	ReasonPolicyTimeout         DenyReason = "POLICY_TIMEOUT"
	ReasonPolicySHAMismatch     DenyReason = "POLICY_SHA_MISMATCH"

	// ReasonMissingRole: a roleless caller is a wiring bug, distinct from OUT_OF_SCOPE.
	ReasonMissingRole DenyReason = "MISSING_ROLE"

	// ReasonApprovalUnavailable: the policy demands approval but no bridge or CEL env is
	// wired. A deployment defect, so it must not collapse into a refusal or an ALLOW.
	ReasonApprovalUnavailable DenyReason = "APPROVAL_UNAVAILABLE"

	// ReasonApprovalDenied: the submission was settled as a deny during the request.
	ReasonApprovalDenied DenyReason = "APPROVAL_DENIED"

	// ReasonPolicyEvalError denies a request whose CEL expression failed
	// to evaluate: an engine fault, not a policy refusal. Still fail closed.
	ReasonPolicyEvalError DenyReason = "POLICY_EVAL_ERROR"
)

func (r DenyReason) Valid() bool {
	switch r {
	case ReasonTenantDeny, ReasonRoleDeny, ReasonOutOfScope,
		ReasonConstraintViolation, ReasonMissingRequiredFilter,
		ReasonCostCapExceeded, ReasonPolicyTimeout, ReasonPolicySHAMismatch,
		ReasonMissingRole, ReasonApprovalUnavailable, ReasonApprovalDenied, ReasonPolicyEvalError,
		// ReasonApprovalTimeout is declared in approvals.go; Valid is default-deny, so keep it listed.
		ReasonApprovalTimeout:
		return true
	default:
		return false
	}
}

type RuleID string

// Now is excluded from ShapeHash; it is used only inside CEL evaluation.
type Operation struct {
	Verb       Verb
	Source     string
	Schema     string
	Table      string
	Columns    []string
	Filters    map[string]string
	Row        map[string]string
	Limit      int
	EstBytes   int64
	EstCredits float64
	Now        time.Time
	// Nil means row-level or un-analyzable.
	Aggregate *Aggregation
}

// Aggregation is computed by the planner, never populated from a caller's stated intent.
type Aggregation struct {
	// GroupBy names the grouping dimensions. Empty with a non-nil
	// Aggregation means a whole-table aggregate such as COUNT(*).
	GroupBy []string
	Funcs   []string
	// MinGroupEstimate is -1 when unavailable; excluded from ShapeHash.
	MinGroupEstimate int64
}

// ShapeHash is the decision-cache key: map-order independent, and excludes Now.
func (op Operation) ShapeHash() string {
	var sb strings.Builder
	sb.WriteString("verb=")
	sb.WriteString(string(op.Verb))
	sb.WriteString("|source=")
	sb.WriteString(op.Source)
	sb.WriteString("|schema=")
	sb.WriteString(op.Schema)
	sb.WriteString("|table=")
	sb.WriteString(op.Table)

	sb.WriteString("|columns=")
	sb.WriteString(canonCols(op.Columns))

	sb.WriteString("|filters=")
	sb.WriteString(canonKV(op.Filters))

	sb.WriteString("|row=")
	sb.WriteString(canonKV(op.Row))

	sb.WriteString("|limit=")
	sb.WriteString(strconv.Itoa(op.Limit))
	sb.WriteString("|bytes=")
	sb.WriteString(strconv.FormatInt(op.EstBytes, 10))
	sb.WriteString("|credits=")
	sb.WriteString(strconv.FormatFloat(op.EstCredits, 'f', -1, 64))

	sb.WriteString("|agg=")
	sb.WriteString(canonAggregate(op.Aggregate))

	sum := sha256.Sum256([]byte(sb.String()))
	return hex.EncodeToString(sum[:])
}

// Length-prefixed so keys or values containing ':', '=' or ';' cannot alias.
func canonKV(m map[string]string) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		v := m[k]
		parts[i] = strconv.Itoa(len(k)) + ":" + k + "=" + strconv.Itoa(len(v)) + ":" + v
	}
	return strings.Join(parts, ";")
}

// Length-prefixed so values containing ',' cannot alias.
func canonCols(cols []string) string {
	if len(cols) == 0 {
		return ""
	}
	sorted := append([]string(nil), cols...)
	sort.Strings(sorted)
	parts := make([]string, len(sorted))
	for i, c := range sorted {
		parts[i] = strconv.Itoa(len(c)) + ":" + c
	}
	return strings.Join(parts, ",")
}

// nil encodes as "none" so a row-level operation never aliases an aggregate one.
func canonAggregate(a *Aggregation) string {
	if a == nil {
		return "none"
	}
	return "groupby=" + canonCols(a.GroupBy) + ";funcs=" + canonCols(a.Funcs)
}

// Caller is a value type; Clone exists so an added pointer field breaks a test
// instead of leaking shared state.
type Caller struct {
	AgentID string
	// RootAgentID is set only for a subagent. Agent-id rules evaluate against it, so a
	// subagent is bound by exactly its root's rules; AgentID stays its own id.
	RootAgentID string `json:",omitempty"`
	Role        string
	TenantID    string
	Region      string
	Attestation string
	IssuedBy    string
	Channel     string `json:",omitempty"`
	// Owner is for audit only and must never influence a decision. omitempty keeps
	// requestDigest byte-identical for ownerless callers.
	Owner string `json:",omitempty"`
}

func (c Caller) Clone() Caller { return c }

// PolicyAgentID is the agent id policy rules are evaluated against: the root
// for a subagent, the caller's own id otherwise.
func (c Caller) PolicyAgentID() string {
	if c.RootAgentID != "" {
		return c.RootAgentID
	}
	return c.AgentID
}

// Sanitise strips RuleIDs, RedactColumns and RowFilter before an agent sees a Decision.
type Decision struct {
	Outcome       Outcome
	Reason        DenyReason
	RuleIDs       []RuleID
	RedactColumns []string
	RowFilter     core.FilterDoc
	RetryAfter    time.Duration
	ApprovalID    string
	// GrantID survives Sanitise: it is an identifier, not a rule triple.
	GrantID       string
	PolicySHA     string
	PolicyVersion string
	DecidedAt     time.Time
	EvalLatency   time.Duration
}

// Sanitise takes a value receiver so the caller's Decision is never mutated.
func (d Decision) Sanitise() Decision {
	d.RuleIDs = nil
	d.RowFilter = core.FilterDoc{}
	d.RedactColumns = nil
	return d
}

// Durations are nanoseconds. Slices are copied so later mutation cannot alter the record.
func (d Decision) AuditFields() map[string]any {
	ruleIDs := append([]RuleID(nil), d.RuleIDs...)
	redactCols := append([]string(nil), d.RedactColumns...)
	return map[string]any{
		"outcome":         d.Outcome.String(),
		"reason":          string(d.Reason),
		"policy_sha":      d.PolicySHA,
		"policy_version":  d.PolicyVersion,
		"decided_at":      d.DecidedAt,
		"eval_latency_ns": d.EvalLatency.Nanoseconds(),
		"retry_after_ns":  d.RetryAfter.Nanoseconds(),
		"approval_id":     d.ApprovalID,
		"grant_id":        d.GrantID,
		"rule_ids":        ruleIDs,
		"row_filter":      rowFilterAuditValue(d.RowFilter),
		"redact_columns":  redactCols,
	}
}

// rowFilterAuditValue emits JSON with every leaf value redacted, never plaintext;
// a marshal error yields a fixed sentinel.
func rowFilterAuditValue(d core.FilterDoc) string {
	b, err := json.Marshal(d)
	if err != nil {
		return "<row_filter_marshal_error>"
	}
	return string(b)
}
