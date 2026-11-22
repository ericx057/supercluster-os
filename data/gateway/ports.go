package gateway

import (
	"context"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type Profiler interface {
	Profile(ctx context.Context, tenant, source, region, rulesetName string, rulesetVersion int64) ([]Metric, error)
}

type Previewer interface {
	Preview(ctx context.Context, tenant, operatorID, name string, version int64) (Preview, error)
}

type JobStatusReader interface {
	Status(ctx context.Context, tenant, jobID string) (JobStatus, error)
}

type Metric struct {
	Family string  `json:"family"`
	Column string  `json:"column,omitempty"`
	Value  float64 `json:"value"`
	Passed bool    `json:"passed"`
}

type Preview struct {
	TenantID        string         `json:"tenant_id"`
	SourceID        string         `json:"source_id"`
	Object          string         `json:"object,omitempty"`
	SampleSize      int            `json:"sample_size"`
	Columns         []ColumnChange `json:"columns,omitempty"`
	QuarantinedRows int            `json:"quarantined_rows"`
}

type ColumnChange struct {
	Column      string `json:"column"`
	Changed     int    `json:"changed"`
	Quarantined int    `json:"quarantined"`
}

type JobStatus struct {
	ID           string        `json:"id"`
	Tenant       string        `json:"tenant,omitempty"`
	State        string        `json:"state"`
	Mode         string        `json:"mode,omitempty"`
	ChunksTotal  int           `json:"chunks_total"`
	ChunksDone   int           `json:"chunks_done"`
	Applied      int           `json:"applied"`
	SkippedFresh int           `json:"skipped_fresh"`
	Unchanged    int           `json:"unchanged"`
	Quarantined  int           `json:"quarantined"`
	SealedRoot   string        `json:"sealed_root,omitempty"`
	Halted       bool          `json:"halted,omitempty"`
	HaltCode     string        `json:"halt_code,omitempty"`
	QualityDelta []MetricDelta `json:"quality_delta,omitempty"`
}

type MetricDelta struct {
	Family string  `json:"family"`
	Column string  `json:"column,omitempty"`
	Before float64 `json:"before"`
	After  float64 `json:"after"`
}

// No raw rows or adapter types cross this port. ParcelIssue returns an opaque bearer wire
// instead of rows; only ParcelOpen, replayed under the presenting caller, returns a result.
type Federator interface {
	FederatedQuery(ctx context.Context, p agent.Principal, q FederatedQuery) (FederatedResult, error)
	Catalog(ctx context.Context, p agent.Principal) (UnifiedSchema, error)
	ParcelIssue(ctx context.Context, p agent.Principal, q FederatedQuery) (string, error)
	ParcelHandoff(ctx context.Context, p agent.Principal, parents []string, to string) (string, error)
	ParcelDelegate(ctx context.Context, p agent.Principal, parents []string, to string) (string, error)
	ParcelOpen(ctx context.Context, p agent.Principal, wire string) (FederatedResult, error)
	ParcelSpend(ctx context.Context, p agent.Principal, req ParcelSpendRequest) (FederatedResult, error)
}

// Redeemer is an assertion compared to the sealed Redeemer: it can narrow, never widen.
// Workflow is the proposer's current cohort, keying the quarantine gate; it is not sealed.
type ParcelSpendRequest struct {
	Wire     string `json:"wire"`
	Redeemer string `json:"redeemer"`
	Workflow string `json:"workflow"`
	// Spends are planned under the intersection of this and the service's scope; it only narrows.
	Scope []string `json:"scope"`
	// Unset means the operator's default agent ceiling, never unlimited.
	BudgetRPM  int    `json:"budget_rpm"`
	BudgetCost int64  `json:"budget_cost"`
	Class      string `json:"class"`
	Source     string `json:"source"`
	Table      string `json:"table"`
}

// Empty Links means union.
type FederatedQuery struct {
	Targets []FederatedTarget
	Links   []string
	Limit   int
	// Aggregate, when set, asks for k-suppressed groups over the one target instead of rows.
	Aggregate *AggregateSpec
}

// Top 0 means all groups.
type AggregateSpec struct {
	GroupBy []string
	Metrics []AggMetric
	OrderBy *AggOrderBy
	Top     int
}

// Column is empty only for count(*).
type AggMetric struct {
	Op     string
	Column string
}

// Label is the metric's output key, such as "avg(salary)" or "count(*)".
func (m AggMetric) Label() string {
	if m.Column == "" {
		return m.Op + "(*)"
	}
	return m.Op + "(" + m.Column + ")"
}

type AggOrderBy struct {
	Key  string
	Desc bool
}

type AggregateResult struct {
	Groups                            []AggGroup
	Suppressed, Omitted, MinGroupSize int
	Complete                          bool
}

// AggGroup holds Keys aligned with GroupBy and Metrics aligned with Metrics.
type AggGroup struct{ Keys, Metrics []AggValue }

// AggValue is a typed scalar as text; Kind is null, int, float, decimal, string, bool or time.
type AggValue struct {
	Kind string
	Text string
}

// Predicates is an input filter, not row output, so it may carry typed core.FilterDoc.
type FederatedTarget struct {
	Source     string
	Object     string
	Predicates core.FilterDoc
	Fields     []string
}

// Records are already redacted.
type FederatedResult struct {
	Records    []FederatedRecord `json:"records"`
	RowCount   int               `json:"row_count"`
	Sources    []string          `json:"sources"`
	LineageID  string            `json:"lineage_id"`
	ContentSHA string            `json:"content_sha"`
	// A keyed HMAC over the parcel's canonical bytes, set only by ParcelOpen; disclosing it
	// confirms no guess about the sealed content.
	ParcelDigest string `json:"parcel_digest,omitempty"`
	// Set only when a join ran: the source whose columns carry the `<source>__<column>` prefix.
	JoinedRightSource string `json:"joined_right_source,omitempty"`
	// Returned in place of rows by a floored direct read; absent on every unfloored response.
	ParcelWire string `json:"parcel_wire,omitempty"`
	Truncated  bool   `json:"-"` // internal: a leg may be incomplete; not on the SDK wire
	// Kinds maps a record key to KindInt/KindFloat/KindBool; absent keys are strings. Internal only.
	Kinds map[string]string `json:"-"`
	// OriginKinds is Kinds per target of a multi-target union. Internal only.
	OriginKinds map[RecordOrigin]map[string]string `json:"-"`
	// Aggregate is the governed aggregate result; Records is nil when it is set. Internal only.
	Aggregate *AggregateResult `json:"-"`
}

// Fields carries only post-redaction string-encoded scalars.
type FederatedRecord struct {
	Fields map[string]string `json:"fields"`
	// Origin is the target a multi-target union row came from; zero otherwise. Internal only.
	Origin RecordOrigin `json:"-"`
}

type RecordOrigin struct {
	Source string
	Object string
}

// UnifiedSchema is the tenant's catalog projection: schema only, never rows.
type UnifiedSchema struct {
	Sources []UnifiedSource `json:"sources"`
}

type UnifiedSource struct {
	Source        string          `json:"source"`
	AuthState     string          `json:"auth_state"`
	Objects       []string        `json:"objects"`
	ObjectSchemas []CatalogObject `json:"object_schemas,omitempty"`
	Fresh         bool            `json:"fresh"`
}

type CatalogObject struct {
	Name    string          `json:"name"`
	Columns []CatalogColumn `json:"columns,omitempty"`
	// AggregateOnly marks an object the caller may aggregate but not read.
	AggregateOnly bool `json:"aggregate_only,omitempty"`
}

// Sensitivity is deliberately absent: a tier label is a classification oracle.
type CatalogColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}
