package quality

import (
	"math"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type MetricFamily int

const (
	FamilyUnspecified MetricFamily = iota
	FamilyCompleteness
	FamilyValidity
	FamilyUniqueness
	FamilyConsistency
	FamilyDistribution
	FamilyDuplicates
)

var familyNames = map[MetricFamily]string{
	FamilyCompleteness: "completeness",
	FamilyValidity:     "validity",
	FamilyUniqueness:   "uniqueness",
	FamilyConsistency:  "consistency",
	FamilyDistribution: "distribution",
	FamilyDuplicates:   "duplicates",
}

func (f MetricFamily) String() string {
	if n, ok := familyNames[f]; ok {
		return n
	}
	return "unspecified"
}

type Severity int

const (
	SeverityOK Severity = iota
	SeverityWarn
	SeverityFail
)

func (s Severity) String() string {
	switch s {
	case SeverityWarn:
		return "warn"
	case SeverityFail:
		return "fail"
	default:
		return "ok"
	}
}

var rateFamilies = map[MetricFamily]bool{
	FamilyCompleteness: true, FamilyValidity: true,
	FamilyUniqueness: true, FamilyDuplicates: true,
}

type MetricResult struct {
	Family     MetricFamily       `json:"family"`
	Object     string             `json:"object"`
	Column     string             `json:"column"`
	Value      float64            `json:"value"`
	Threshold  float64            `json:"threshold"`
	Severity   Severity           `json:"severity"`
	Estimated  bool               `json:"estimated"`
	SampleSize int64              `json:"sample_size,omitempty"`
	Label      string             `json:"label,omitempty"`
	Detail     map[string]float64 `json:"detail,omitempty"`
}

func (m MetricResult) Validate() error {
	if m.Object == "" {
		return core.New(core.INVALID_QUERY, "quality: metric result empty object")
	}
	columnOptional := m.Family == FamilyDuplicates || m.Family == FamilyConsistency
	if m.Column == "" && !columnOptional {
		return core.New(core.INVALID_QUERY, "quality: metric result empty column")
	}
	if math.IsNaN(m.Value) || math.IsInf(m.Value, 0) {
		return core.New(core.INVALID_QUERY, "quality: non-finite metric value")
	}
	if math.IsNaN(m.Threshold) || math.IsInf(m.Threshold, 0) {
		return core.New(core.INVALID_QUERY, "quality: non-finite metric threshold")
	}
	if rateFamilies[m.Family] && (m.Value < 0 || m.Value > 1) {
		return core.New(core.INVALID_QUERY, "quality: rate metric out of range")
	}
	if m.SampleSize < 0 {
		return core.New(core.INVALID_QUERY, "quality: negative sample size")
	}
	return nil
}

type Thresholds struct {
	MaxNullRate      float64 `json:"max_null_rate"`
	MaxInvalidRate   float64 `json:"max_invalid_rate"`
	MinDistinctRatio float64 `json:"min_distinct_ratio"`
	MaxDuplicateRate float64 `json:"max_duplicate_rate"`
}

type ColumnSpec struct {
	Name       string     `json:"name"`
	ExpectType string     `json:"expect_type,omitempty"`
	Regex      string     `json:"regex,omitempty"`
	Reference  []string   `json:"reference,omitempty"`
	Thresholds Thresholds `json:"thresholds"`
}

type ProfileSpec struct {
	Object      string       `json:"object"`
	Columns     []ColumnSpec `json:"columns"`
	KeyTuples   [][]string   `json:"key_tuples,omitempty"`
	Invariants  []string     `json:"invariants,omitempty"`
	MaxKeyArity int          `json:"max_key_arity,omitempty"`
}

type ProfileResult struct {
	TenantID   string         `json:"tenant_id"`
	SourceID   string         `json:"source_id"`
	Object     string         `json:"object"`
	Metrics    []MetricResult `json:"metrics"`
	ProducedAt time.Time      `json:"produced_at"`
}
