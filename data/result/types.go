package result

import (
	"sort"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ColumnKind int

const (
	KindNull ColumnKind = iota
	KindString
	KindInt64
	KindFloat64
	KindBool
	KindBytes
	KindTime
)

func (k ColumnKind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindString:
		return "string"
	case KindInt64:
		return "int64"
	case KindFloat64:
		return "float64"
	case KindBool:
		return "bool"
	case KindBytes:
		return "bytes"
	case KindTime:
		return "time"
	default:
		return "unknown"
	}
}

type Value struct {
	StringVal  string    `json:"string_val,omitempty"`
	Int64Val   int64     `json:"int64_val,omitempty"`
	Float64Val float64   `json:"float64_val,omitempty"`
	BoolVal    bool      `json:"bool_val,omitempty"`
	BytesVal   []byte    `json:"bytes_val,omitempty"`
	TimeVal    time.Time `json:"time_val,omitempty"`
	IsNull     bool      `json:"is_null,omitempty"`
}

type Column struct {
	Name  string     `json:"name"`
	Kind  ColumnKind `json:"kind"`
	Value Value      `json:"value"`
}

type Row struct {
	Columns []Column `json:"columns,omitempty"`
}

func (r Row) Copy() Row {
	if len(r.Columns) == 0 {
		return Row{}
	}
	cols := make([]Column, len(r.Columns))
	for i, c := range r.Columns {
		copied := c
		if len(c.Value.BytesVal) > 0 {
			b := make([]byte, len(c.Value.BytesVal))
			copy(b, c.Value.BytesVal)
			copied.Value.BytesVal = b
		}
		cols[i] = copied
	}
	return Row{Columns: cols}
}

type RedactionAction int

const (
	ActionNone RedactionAction = iota
	ActionHash
	ActionMask
	ActionNull
	ActionSummarise
	ActionDrop
	// The scrubber runs every registered pattern over this column.
	ActionScrubText
)

func (a RedactionAction) String() string {
	switch a {
	case ActionNone:
		return "none"
	case ActionHash:
		return "hash"
	case ActionMask:
		return "mask"
	case ActionNull:
		return "null"
	case ActionSummarise:
		return "summarise"
	case ActionDrop:
		return "drop"
	case ActionScrubText:
		return "scrub_text"
	default:
		return "unknown"
	}
}

const MaskPatternGeneric = "generic"

// MaskPattern is ssn, credit_card, email, generic or empty.
type RedactionRule struct {
	Column      string          `json:"column"`
	Action      RedactionAction `json:"action"`
	MaskPattern string          `json:"mask_pattern,omitempty"`
}

type PolicyMeta struct {
	Tenant           string          `json:"tenant"`
	PolicyVersion    int64           `json:"policy_version"`
	Region           string          `json:"region,omitempty"`
	Rules            []RedactionRule `json:"rules,omitempty"`
	RowFilter        core.FilterDoc  `json:"row_filter"`
	ScrubberPatterns []string        `json:"scrubber_patterns,omitempty"`
	PerRowHash       bool            `json:"per_row_hash,omitempty"`
	Limits           LimitsConfig    `json:"limits"`
}

type LimitsConfig struct {
	MaxBytes             int64         `json:"max_bytes,omitempty"`
	MaxRows              int64         `json:"max_rows,omitempty"`
	StreamMaxBytes       int64         `json:"stream_max_bytes,omitempty"`
	StreamMaxDuration    time.Duration `json:"stream_max_duration,omitempty"`
	StreamIdleTimeout    time.Duration `json:"stream_idle_timeout,omitempty"`
	MaxConcurrentStreams int32         `json:"max_concurrent_streams,omitempty"`
}

const (
	defaultMaxBytes             = int64(4 * 1024 * 1024)
	defaultMaxRows              = int64(1000)
	defaultStreamMaxBytes       = int64(100 * 1024 * 1024)
	defaultStreamMaxDuration    = 5 * time.Minute
	defaultStreamIdleTimeout    = 30 * time.Second
	defaultMaxConcurrentStreams = int32(100)
)

func (c LimitsConfig) WithDefaults() LimitsConfig {
	out := c
	if out.MaxBytes <= 0 {
		out.MaxBytes = defaultMaxBytes
	}
	if out.MaxRows <= 0 {
		out.MaxRows = defaultMaxRows
	}
	if out.StreamMaxBytes <= 0 {
		out.StreamMaxBytes = defaultStreamMaxBytes
	}
	if out.StreamMaxDuration <= 0 {
		out.StreamMaxDuration = defaultStreamMaxDuration
	}
	if out.StreamIdleTimeout <= 0 {
		out.StreamIdleTimeout = defaultStreamIdleTimeout
	}
	if out.MaxConcurrentStreams <= 0 {
		out.MaxConcurrentStreams = defaultMaxConcurrentStreams
	}
	return out
}

type StageStats struct {
	ColumnsRedacted []string `json:"columns_redacted,omitempty"`
	RowsDropped     int64    `json:"rows_dropped,omitempty"`
	BytesProcessed  int64    `json:"bytes_processed,omitempty"`
	RowsScrubbed    int64    `json:"rows_scrubbed,omitempty"`
	Truncated       bool     `json:"truncated,omitempty"`
	Cursor          string   `json:"cursor,omitempty"`
	ContentSHA256   string   `json:"content_sha256,omitempty"`
	PerRowHashes    []string `json:"per_row_hashes,omitempty"`
}

// Counters add, column names union sorted, Truncated ORs; later non-empty values win.
func (a StageStats) Merge(b StageStats) StageStats {
	return StageStats{
		ColumnsRedacted: mergeColumnNames(a.ColumnsRedacted, b.ColumnsRedacted),
		RowsDropped:     a.RowsDropped + b.RowsDropped,
		BytesProcessed:  a.BytesProcessed + b.BytesProcessed,
		RowsScrubbed:    a.RowsScrubbed + b.RowsScrubbed,
		Truncated:       a.Truncated || b.Truncated,
		Cursor:          lastNonEmpty(a.Cursor, b.Cursor),
		ContentSHA256:   lastNonEmpty(a.ContentSHA256, b.ContentSHA256),
		PerRowHashes:    lastNonEmptySlice(a.PerRowHashes, b.PerRowHashes),
	}
}

func lastNonEmpty(a, b string) string {
	if b != "" {
		return b
	}
	return a
}

func lastNonEmptySlice(a, b []string) []string {
	if len(b) > 0 {
		return b
	}
	return a
}

// nil when both are empty so the zero StageStats round-trips through reflect.DeepEqual.
func mergeColumnNames(a, b []string) []string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, n := range a {
		seen[n] = struct{}{}
	}
	for _, n := range b {
		seen[n] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
