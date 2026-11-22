package core

import (
	"context"
	"encoding/json"
	"time"
)

type AdapterID string

type ConnectionConfig struct {
	Tenant    string    `json:"tenant"`
	SourceID  string    `json:"source_id"`
	Endpoint  string    `json:"endpoint"`
	AdapterID AdapterID `json:"adapter_id"`
	// SecretRef points into the secrets manager; the raw secret is never marshalled.
	SecretRef string `json:"secret_ref"`
	// Options values must be scalar metadata, never row values.
	Options map[string]string `json:"options,omitempty"`
}

// The Capabilities zero value reports every feature unsupported.
type Capabilities struct {
	SupportsStreaming     bool `json:"supports_streaming"`
	SupportsTransactions  bool `json:"supports_transactions"`
	SupportsSubscriptions bool `json:"supports_subscriptions"`
	SupportsSchemaWrite   bool `json:"supports_schema_write"`
	SupportsAggregation   bool `json:"supports_aggregation"`
	SupportsAsyncQuery    bool `json:"supports_async_query"`
	// SupportsPerRowHashing: the adapter must hash the same bytes at write time and at lineage-query time.
	SupportsPerRowHashing bool `json:"supports_per_row_hashing"`
	// MaxResultBytes is in bytes; zero means the dispatcher default.
	MaxResultBytes int64 `json:"max_result_bytes"`
	// MaxRowsPerQuery: zero means the dispatcher default.
	MaxRowsPerQuery  int64            `json:"max_rows_per_query"`
	ConsistencyModel ConsistencyModel `json:"consistency_model"`
}

type HealthStatus int

const (
	HealthUnspecified HealthStatus = iota
	HealthHealthy
	HealthDegraded
	HealthUnhealthy
)

func (h HealthStatus) String() string {
	switch h {
	case HealthHealthy:
		return "healthy"
	case HealthDegraded:
		return "degraded"
	case HealthUnhealthy:
		return "unhealthy"
	default:
		return "unspecified"
	}
}

func (h HealthStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal(h.String())
}

type CircuitState int

const (
	CircuitUnspecified CircuitState = iota
	CircuitClosed
	CircuitHalfOpen
	CircuitOpen
)

func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitHalfOpen:
		return "half_open"
	case CircuitOpen:
		return "open"
	default:
		return "unspecified"
	}
}

func (s CircuitState) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

// Health.Detail holds operator-readable notes only, never row values or schema content.
type Health struct {
	Status HealthStatus `json:"status"`
	// LatencyMs is recent p50 round-trip latency.
	LatencyMs    float64      `json:"latency_ms"`
	ConnPoolUsed int          `json:"conn_pool_used"`
	ConnPoolMax  int          `json:"conn_pool_max"`
	CircuitState CircuitState `json:"circuit_state"`
	// LastSuccessUnix is the most recent successful operation, Unix seconds.
	LastSuccessUnix int64             `json:"last_success_unix"`
	Detail          map[string]string `json:"detail,omitempty"`
}

type Schema struct {
	TenantID       string    `json:"tenant_id"`
	SourceID       string    `json:"source_id"`
	AdapterID      AdapterID `json:"adapter_id"`
	AdapterVersion string    `json:"adapter_version"`
	// SchemaVersion is zero on a freshly-introspected, uncatalogued schema.
	SchemaVersion int64          `json:"schema_version,omitempty"`
	RefreshedAt   time.Time      `json:"refreshed_at"`
	Objects       []SchemaObject `json:"objects,omitempty"`
}

type SchemaObject struct {
	Name string `json:"name"`
	// Kind classifies the object, e.g. "table" or "bucket". Adapter families
	// define their own kind vocabulary.
	Kind       string         `json:"kind"`
	Columns    []SchemaColumn `json:"columns,omitempty"`
	Annotation *Annotation    `json:"annotation,omitempty"`
}

type SchemaColumn struct {
	Name string `json:"name"`
	// DataType is the adapter-native type name, not normalised to a common
	// vocabulary.
	DataType   string      `json:"data_type"`
	Nullable   bool        `json:"nullable"`
	Annotation *Annotation `json:"annotation,omitempty"`
}

// No formatting path emits a FilterValue's value; plaintext access goes through UnwrapPlaintext.
type FilterValue struct {
	kind  FilterKind
	value any
}

type FilterKind int

const (
	FilterKindUnspecified FilterKind = iota
	FilterKindNull
	FilterKindString
	FilterKindInt64
	FilterKindFloat64
	FilterKindBool
	FilterKindBytes
	FilterKindTime
)

func (k FilterKind) String() string {
	switch k {
	case FilterKindNull:
		return "null"
	case FilterKindString:
		return "string"
	case FilterKindInt64:
		return "int64"
	case FilterKindFloat64:
		return "float64"
	case FilterKindBool:
		return "bool"
	case FilterKindBytes:
		return "bytes"
	case FilterKindTime:
		return "time"
	default:
		return "unspecified"
	}
}

func (v FilterValue) Kind() FilterKind { return v.kind }

func (v FilterValue) String() string { return "<redacted>" }

func (v FilterValue) MarshalText() ([]byte, error) {
	return []byte("<redacted>"), nil
}

// MarshalJSON emits the kind but never the value, so a forgotten redaction in
// an audit entry cannot leak one.
func (v FilterValue) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Kind     string `json:"kind"`
		Redacted bool   `json:"redacted"`
	}{
		Kind:     v.kind.String(),
		Redacted: true,
	})
}

func NewStringFilterValue(s string) FilterValue {
	return FilterValue{kind: FilterKindString, value: s}
}

func NewInt64FilterValue(n int64) FilterValue {
	return FilterValue{kind: FilterKindInt64, value: n}
}

func NewFloat64FilterValue(f float64) FilterValue {
	return FilterValue{kind: FilterKindFloat64, value: f}
}

func NewBoolFilterValue(b bool) FilterValue {
	return FilterValue{kind: FilterKindBool, value: b}
}

// NewBytesFilterValue retains the slice; callers must not mutate it after wrapping.
func NewBytesFilterValue(b []byte) FilterValue {
	return FilterValue{kind: FilterKindBytes, value: b}
}

func NewTimeFilterValue(t time.Time) FilterValue {
	return FilterValue{kind: FilterKindTime, value: t}
}

func NewNullFilterValue() FilterValue {
	return FilterValue{kind: FilterKindNull, value: nil}
}

// UnwrapPlaintext is the one grep-able seam for plaintext access.
func UnwrapPlaintext(v FilterValue) (any, bool) {
	if v.kind == FilterKindUnspecified || v.kind == FilterKindNull {
		return nil, v.kind == FilterKindNull
	}
	return v.value, true
}

type FilterOp int

const (
	FilterOpUnspecified FilterOp = iota
	FilterOpEq
	FilterOpNe
	FilterOpLt
	FilterOpLe
	FilterOpGt
	FilterOpGe
	FilterOpIn
	FilterOpNotIn
	FilterOpAnd
	FilterOpOr
	FilterOpNot
	FilterOpExists
	FilterOpRegex
	FilterOpBetween
)

func (o FilterOp) String() string {
	switch o {
	case FilterOpEq:
		return "eq"
	case FilterOpNe:
		return "ne"
	case FilterOpLt:
		return "lt"
	case FilterOpLe:
		return "le"
	case FilterOpGt:
		return "gt"
	case FilterOpGe:
		return "ge"
	case FilterOpIn:
		return "in"
	case FilterOpNotIn:
		return "not_in"
	case FilterOpAnd:
		return "and"
	case FilterOpOr:
		return "or"
	case FilterOpNot:
		return "not"
	case FilterOpExists:
		return "exists"
	case FilterOpRegex:
		return "regex"
	case FilterOpBetween:
		return "between"
	default:
		return "unspecified"
	}
}

// Leaf FilterNodes carry Field and Values; logical nodes (And, Or, Not) carry Children.
type FilterNode struct {
	Op       FilterOp      `json:"op"`
	Field    string        `json:"field,omitempty"`
	Values   []FilterValue `json:"values,omitempty"`
	Children []FilterNode  `json:"children,omitempty"`
}

type FilterDoc struct {
	Root FilterNode `json:"root"`
}

type SortDirection int

const (
	SortAsc SortDirection = iota
	SortDesc
)

func (d SortDirection) String() string {
	if d == SortDesc {
		return "desc"
	}
	return "asc"
}

type SortClause struct {
	Field     string        `json:"field"`
	Direction SortDirection `json:"direction"`
}

type Operation int

const (
	OperationUnspecified Operation = iota
	OperationSelect
	OperationGet
	OperationScan
	OperationCount
)

func (o Operation) String() string {
	switch o {
	case OperationSelect:
		return "select"
	case OperationGet:
		return "get"
	case OperationScan:
		return "scan"
	case OperationCount:
		return "count"
	default:
		return "unspecified"
	}
}

type Query struct {
	Source    string    `json:"source"`
	Operation Operation `json:"operation"`
	Target    string    `json:"target"`
	Filter    FilterDoc `json:"filter"`
	// Projection is the set of fields to return. "*" is permitted only when
	// policy allows.
	Projection []string               `json:"projection,omitempty"`
	OrderBy    []SortClause           `json:"order_by,omitempty"`
	Limit      int                    `json:"limit,omitempty"`
	Offset     int                    `json:"offset,omitempty"`
	Cursor     string                 `json:"cursor,omitempty"`
	Parameters map[string]FilterValue `json:"parameters,omitempty"`
	// Deadline is clamped by the dispatcher's policy.
	Deadline    time.Duration    `json:"deadline"`
	Consistency ConsistencyModel `json:"consistency"`
}

type MutationVerb int

const (
	MutationVerbUnspecified MutationVerb = iota
	MutationVerbInsert
	MutationVerbUpdate
	MutationVerbUpsert
	MutationVerbDelete
)

func (v MutationVerb) String() string {
	switch v {
	case MutationVerbInsert:
		return "insert"
	case MutationVerbUpdate:
		return "update"
	case MutationVerbUpsert:
		return "upsert"
	case MutationVerbDelete:
		return "delete"
	default:
		return "unspecified"
	}
}

type Mutation struct {
	Source string       `json:"source"`
	Verb   MutationVerb `json:"verb"`
	Target string       `json:"target"`
	// Record is the typed payload. Update and Delete supply the changed
	// columns plus Conditions.
	Record map[string]FilterValue `json:"record,omitempty"`
	// IdempotencyKey is mandatory for non-idempotent verbs.
	IdempotencyKey  string    `json:"idempotency_key"`
	Conditions      FilterDoc `json:"conditions"`
	ExpectedVersion int64     `json:"expected_version,omitempty"`
	// Deadline is clamped by the dispatcher's policy.
	Deadline time.Duration `json:"deadline"`
	// DerivedFrom is the agent's declared causal origin, fed into the lineage chain.
	DerivedFrom []string `json:"derived_from,omitempty"`
}

// An empty Conditions root is match-all, so RequireMutationConditions rejects update, upsert
// and delete without one. Insert is always allowed.
func RequireMutationConditions(m Mutation) error {
	if m.Conditions.Root.Op != FilterOpUnspecified {
		return nil
	}
	switch m.Verb {
	case MutationVerbUpdate:
		return New(INVALID_QUERY, "update_missing_conditions")
	case MutationVerbUpsert:
		return New(INVALID_QUERY, "upsert_missing_conditions")
	case MutationVerbDelete:
		return New(INVALID_QUERY, "delete_missing_conditions")
	}
	return nil
}

type Result struct {
	ResultID       string    `json:"result_id"`
	AdapterID      AdapterID `json:"adapter_id"`
	AdapterVersion string    `json:"adapter_version"`
	// RowCount is what flowed through the adapter, which MAY differ from what
	// the agent sees after redaction and row filtering.
	RowCount  int64 `json:"row_count"`
	BytesRead int64 `json:"bytes_read"`
	// ContentSHA256 is set by the dispatcher after redaction, never by the adapter.
	ContentSHA256 string `json:"content_sha256,omitempty"`
	Cursor        string `json:"cursor,omitempty"`
	Truncated     bool   `json:"truncated,omitempty"`
	Redacted      bool   `json:"redacted,omitempty"`
	// RedactedColumns must be recorded in the audit chain.
	RedactedColumns []string `json:"redacted_columns,omitempty"`
	// Consistency is what the adapter actually honoured.
	Consistency ConsistencyModel `json:"consistency"`
}

func (r Result) WithRedaction(columns []string) Result {
	out := r
	out.Redacted = true
	if len(columns) > 0 {
		cp := make([]string, len(columns))
		copy(cp, columns)
		out.RedactedColumns = cp
	}
	return out
}

type ResultStream interface {
	// Next returns false on end-of-stream or error; call Err to tell them apart.
	Next(ctx context.Context) bool
	Err() error
	// Close is idempotent.
	Close() error
}

// Subscriptions are read-only in v1.
type Subscription struct {
	Target string    `json:"target"`
	Filter FilterDoc `json:"filter"`
	Cursor string    `json:"cursor,omitempty"`
}

type Watch interface {
	// Close is idempotent.
	Close() error
}

// TxnFunc commits when it returns nil and rolls back on any error.
type TxnFunc func(ctx context.Context, txn Connection) error

type Row struct {
	Values []any
}

type Parameter struct {
	Name  string
	Value any
	Kind  FilterKind
}
