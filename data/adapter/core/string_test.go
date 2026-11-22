package core_test

import (
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestOperationStringTable(t *testing.T) {
	t.Parallel()
	table := map[core.Operation]string{
		core.OperationUnspecified: "unspecified",
		core.OperationSelect:      "select",
		core.OperationGet:         "get",
		core.OperationScan:        "scan",
		core.OperationCount:       "count",
	}
	for op, want := range table {
		if got := op.String(); got != want {
			t.Errorf("Operation(%d).String() = %q; want %q", int(op), got, want)
		}
	}
	if got := core.Operation(99).String(); got != "unspecified" {
		t.Errorf("Operation(99).String() = %q; want unspecified", got)
	}
}

func TestSortDirectionStringTable(t *testing.T) {
	t.Parallel()
	if got := core.SortAsc.String(); got != "asc" {
		t.Errorf("SortAsc.String() = %q; want asc", got)
	}
	if got := core.SortDesc.String(); got != "desc" {
		t.Errorf("SortDesc.String() = %q; want desc", got)
	}
}

func TestMutationVerbStringTable(t *testing.T) {
	t.Parallel()
	table := map[core.MutationVerb]string{
		core.MutationVerbUnspecified: "unspecified",
		core.MutationVerbInsert:      "insert",
		core.MutationVerbUpdate:      "update",
		core.MutationVerbUpsert:      "upsert",
		core.MutationVerbDelete:      "delete",
	}
	for v, want := range table {
		if got := v.String(); got != want {
			t.Errorf("MutationVerb(%d).String() = %q; want %q", int(v), got, want)
		}
	}
}

func TestHealthStatusStringTable(t *testing.T) {
	t.Parallel()
	table := map[core.HealthStatus]string{
		core.HealthUnspecified: "unspecified",
		core.HealthHealthy:     "healthy",
		core.HealthDegraded:    "degraded",
		core.HealthUnhealthy:   "unhealthy",
	}
	for s, want := range table {
		if got := s.String(); got != want {
			t.Errorf("HealthStatus(%d).String() = %q; want %q", int(s), got, want)
		}
	}
}

func TestCircuitStateStringTable(t *testing.T) {
	t.Parallel()
	table := map[core.CircuitState]string{
		core.CircuitUnspecified: "unspecified",
		core.CircuitClosed:      "closed",
		core.CircuitHalfOpen:    "half_open",
		core.CircuitOpen:        "open",
	}
	for s, want := range table {
		if got := s.String(); got != want {
			t.Errorf("CircuitState(%d).String() = %q; want %q", int(s), got, want)
		}
	}
}

func TestFilterKindStringTable(t *testing.T) {
	t.Parallel()
	table := map[core.FilterKind]string{
		core.FilterKindUnspecified: "unspecified",
		core.FilterKindNull:        "null",
		core.FilterKindString:      "string",
		core.FilterKindInt64:       "int64",
		core.FilterKindFloat64:     "float64",
		core.FilterKindBool:        "bool",
		core.FilterKindBytes:       "bytes",
		core.FilterKindTime:        "time",
	}
	for k, want := range table {
		if got := k.String(); got != want {
			t.Errorf("FilterKind(%d).String() = %q; want %q", int(k), got, want)
		}
	}
}

func TestFilterOpStringTable(t *testing.T) {
	t.Parallel()
	table := map[core.FilterOp]string{
		core.FilterOpUnspecified: "unspecified",
		core.FilterOpEq:          "eq",
		core.FilterOpNe:          "ne",
		core.FilterOpLt:          "lt",
		core.FilterOpLe:          "le",
		core.FilterOpGt:          "gt",
		core.FilterOpGe:          "ge",
		core.FilterOpIn:          "in",
		core.FilterOpNotIn:       "not_in",
		core.FilterOpAnd:         "and",
		core.FilterOpOr:          "or",
		core.FilterOpNot:         "not",
		core.FilterOpExists:      "exists",
		core.FilterOpRegex:       "regex",
		core.FilterOpBetween:     "between",
	}
	for op, want := range table {
		if got := op.String(); got != want {
			t.Errorf("FilterOp(%d).String() = %q; want %q", int(op), got, want)
		}
	}
}

func TestErrorCodeUnknownFallsBackToCanonical(t *testing.T) {
	t.Parallel()
	if got := core.ErrorCode(987).String(); got != "UNKNOWN" {
		t.Errorf("ErrorCode(987).String() = %q; want UNKNOWN", got)
	}
}

func TestErrorNewProducesCleanSurface(t *testing.T) {
	t.Parallel()
	e := core.New(core.FEATURE_DISABLED, "Stream not supported")
	if e == nil {
		t.Fatal("New returned nil")
	}
	if e.Code != core.FEATURE_DISABLED {
		t.Errorf("Code = %s; want FEATURE_DISABLED", e.Code)
	}
	if e.Unwrap() != nil {
		t.Errorf("Unwrap should be nil")
	}
	s := e.Error()
	if !strings.Contains(s, "FEATURE_DISABLED") || !strings.Contains(s, "Stream not supported") {
		t.Errorf("Error() = %q; want canonical code + message", s)
	}
}

func TestErrorIsMatchesByCanonicalCode(t *testing.T) {
	t.Parallel()
	a := core.New(core.PERMISSION_DENIED, "x")
	b := core.New(core.PERMISSION_DENIED, "y")
	c := core.New(core.INVALID_QUERY, "z")
	if !a.Is(b) {
		t.Errorf("same code should compare equal")
	}
	if a.Is(c) {
		t.Errorf("different code should not compare equal")
	}
	if a.Is(nil) {
		t.Errorf("non-nil *Error should not match nil")
	}
}

func TestErrorNilSurfaceIsSafe(t *testing.T) {
	t.Parallel()
	var e *core.Error
	if got := e.Error(); got != "" {
		t.Errorf("nil.Error() = %q; want \"\"", got)
	}
	if got := e.String(); got != "" {
		t.Errorf("nil.String() = %q; want \"\"", got)
	}
	if got := e.Unwrap(); got != nil {
		t.Errorf("nil.Unwrap() = %v; want nil", got)
	}
	b, err := e.MarshalJSON()
	if err != nil {
		t.Fatalf("nil.MarshalJSON err: %v", err)
	}
	if string(b) != "null" {
		t.Errorf("nil.MarshalJSON = %s; want null", b)
	}
}
