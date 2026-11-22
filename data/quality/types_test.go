package quality

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMetricFamilyString(t *testing.T) {
	cases := map[MetricFamily]string{
		FamilyCompleteness: "completeness",
		FamilyValidity:     "validity",
		FamilyUniqueness:   "uniqueness",
		FamilyConsistency:  "consistency",
		FamilyDistribution: "distribution",
		FamilyDuplicates:   "duplicates",
		MetricFamily(99):   "unspecified",
	}
	for f, want := range cases {
		if got := f.String(); got != want {
			t.Errorf("MetricFamily(%d).String() = %q, want %q", int(f), got, want)
		}
	}
}

func TestSeverityString(t *testing.T) {
	cases := []struct {
		sev  Severity
		want string
	}{
		{SeverityOK, "ok"},
		{SeverityWarn, "warn"},
		{SeverityFail, "fail"},
		{Severity(99), "ok"},
	}
	for _, tc := range cases {
		if got := tc.sev.String(); got != tc.want {
			t.Errorf("Severity(%d).String() = %q, want %q", int(tc.sev), got, tc.want)
		}
	}
}

func TestMetricResultValidate(t *testing.T) {
	good := MetricResult{Family: FamilyCompleteness, Object: "users", Column: "email", Value: 0.1, Threshold: 0.2, Severity: SeverityOK}
	if err := good.Validate(); err != nil {
		t.Fatalf("good.Validate() = %v, want nil", err)
	}
	bad := MetricResult{Family: FamilyCompleteness, Object: "", Column: "email"}
	err := bad.Validate()
	if err == nil {
		t.Fatal("empty object: Validate() = nil, want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY core.Error, got %v", err)
	}
	if (MetricResult{Family: FamilyCompleteness, Object: "u", Column: "c", Value: 1.5}).Validate() == nil {
		t.Error("value 1.5 for a rate family: Validate() = nil, want error")
	}
	if err := (MetricResult{Family: FamilyCompleteness, Object: "u", Column: ""}).Validate(); err == nil {
		t.Error("empty column for completeness: Validate() = nil, want error")
	}
	if err := (MetricResult{Family: FamilyDuplicates, Object: "u", Column: ""}).Validate(); err != nil {
		t.Errorf("duplicates with empty column: Validate() = %v, want nil", err)
	}
	if err := (MetricResult{Family: FamilyConsistency, Object: "u", Column: ""}).Validate(); err != nil {
		t.Errorf("consistency with empty column: Validate() = %v, want nil", err)
	}
	if err := (MetricResult{Family: FamilyCompleteness, Object: "u", Column: "c", SampleSize: -1}).Validate(); err == nil {
		t.Error("negative sample size: Validate() = nil, want error")
	}
}
