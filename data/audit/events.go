package audit

import (
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type DataIntentEvent struct {
	EventID        string         `json:"event_id"`
	TenantID       string         `json:"tenant_id"`
	PrincipalID    string         `json:"principal_id"`
	SourceID       string         `json:"source_id"`
	AdapterID      core.AdapterID `json:"adapter_id"`
	AdapterVersion string         `json:"adapter_version"`
	Operation      string         `json:"operation"`
	Target         string         `json:"target"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
	PolicyVersion  int64          `json:"policy_version"`
	QueryHash      string         `json:"query_hash"`
	Timestamp      time.Time      `json:"timestamp"`
}

type DataResultEvent struct {
	EventID         string         `json:"event_id"`
	IntentEventID   string         `json:"intent_event_id"`
	TenantID        string         `json:"tenant_id"`
	PrincipalID     string         `json:"principal_id"`
	SourceID        string         `json:"source_id"`
	AdapterID       core.AdapterID `json:"adapter_id"`
	AdapterVersion  string         `json:"adapter_version"`
	Operation       string         `json:"operation"`
	Target          string         `json:"target"`
	Code            core.ErrorCode `json:"code"`
	Retryable       bool           `json:"retryable"`
	RowsScanned     int64          `json:"rows_scanned"`
	RowsReturned    int64          `json:"rows_returned"`
	BytesReturned   int64          `json:"bytes_returned"`
	ColumnsRedacted []string       `json:"columns_redacted,omitempty"`
	RowsDropped     int64          `json:"rows_dropped"`
	LatencyMs       float64        `json:"latency_ms"`
	Timestamp       time.Time      `json:"timestamp"`
}

type DataDeniedEvent struct {
	EventID      string         `json:"event_id"`
	TenantID     string         `json:"tenant_id"`
	PrincipalID  string         `json:"principal_id"`
	SourceID     string         `json:"source_id"`
	AdapterID    core.AdapterID `json:"adapter_id"`
	Operation    string         `json:"operation"`
	Target       string         `json:"target"`
	Reason       core.ErrorCode `json:"reason"`
	PolicyRuleID string         `json:"policy_rule_id,omitempty"`
	Timestamp    time.Time      `json:"timestamp"`
}

type SourceRegisteredEvent struct {
	EventID     string         `json:"event_id"`
	TenantID    string         `json:"tenant_id"`
	OperatorID  string         `json:"operator_id"`
	SourceID    string         `json:"source_id"`
	AdapterID   core.AdapterID `json:"adapter_id"`
	DisplayName string         `json:"display_name"`
	Sensitivity string         `json:"sensitivity"`
	Region      string         `json:"region"`
	Timestamp   time.Time      `json:"timestamp"`
}

type SourceUpdatedEvent struct {
	EventID       string         `json:"event_id"`
	TenantID      string         `json:"tenant_id"`
	OperatorID    string         `json:"operator_id"`
	SourceID      string         `json:"source_id"`
	AdapterID     core.AdapterID `json:"adapter_id"`
	ChangedFields []string       `json:"changed_fields,omitempty"`
	Timestamp     time.Time      `json:"timestamp"`
}

type SourceRemovedEvent struct {
	EventID    string         `json:"event_id"`
	TenantID   string         `json:"tenant_id"`
	OperatorID string         `json:"operator_id"`
	SourceID   string         `json:"source_id"`
	AdapterID  core.AdapterID `json:"adapter_id"`
	Reason     string         `json:"reason,omitempty"`
	Timestamp  time.Time      `json:"timestamp"`
}

type RedactionKeyRotatedEvent struct {
	EventID    string    `json:"event_id"`
	TenantID   string    `json:"tenant_id"`
	OldVersion int       `json:"old_version"`
	NewVersion int       `json:"new_version"`
	Timestamp  time.Time `json:"timestamp"`
}

type ColumnChange struct {
	Column string `json:"column"`
	Count  int    `json:"count"`
}

type CleanApplyEvent struct {
	EventID         string         `json:"event_id"`
	TenantID        string         `json:"tenant_id"`
	Source          string         `json:"source"`
	Target          string         `json:"target"`
	RulesetName     string         `json:"ruleset_name"`
	RulesetVersion  int64          `json:"ruleset_version"`
	PolicyVersion   int64          `json:"policy_version,omitempty"`
	Strategy        string         `json:"strategy"`
	Applied         int            `json:"applied"`
	SkippedFresh    int            `json:"skipped_fresh"`
	Unchanged       int            `json:"unchanged"`
	QuarantineCount int            `json:"quarantine_count"`
	ColumnChanges   []ColumnChange `json:"column_changes,omitempty"`
	BeforeRowHash   string         `json:"before_row_hash,omitempty"`
	AfterRowHash    string         `json:"after_row_hash,omitempty"`
	Timestamp       time.Time      `json:"timestamp"`
}

type CleanJobAnchorEvent struct {
	EventID        string    `json:"event_id"`
	JobID          string    `json:"job_id"`
	TenantID       string    `json:"tenant_id"`
	Source         string    `json:"source"`
	Target         string    `json:"target"`
	RulesetName    string    `json:"ruleset_name"`
	RulesetVersion int64     `json:"ruleset_version"`
	Strategy       string    `json:"strategy"`
	Mode           string    `json:"mode"`
	ScopeDigest    string    `json:"scope_digest"`
	StartSeq       int64     `json:"start_seq"`
	Timestamp      time.Time `json:"timestamp"`
}

type CleanJobSealEvent struct {
	EventID            string    `json:"event_id"`
	JobID              string    `json:"job_id"`
	TenantID           string    `json:"tenant_id"`
	SubChainRoot       string    `json:"sub_chain_root"`
	ChunkCount         int       `json:"chunk_count"`
	Applied            int       `json:"applied"`
	QuarantineCount    int       `json:"quarantine_count"`
	Reconciled         bool      `json:"reconciled"`
	QualityDeltaDigest string    `json:"quality_delta_digest"`
	EndSeq             int64     `json:"end_seq"`
	Timestamp          time.Time `json:"timestamp"`
}
