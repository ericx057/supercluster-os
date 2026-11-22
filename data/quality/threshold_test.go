package quality

import (
	"testing"
	"time"
)

func TestFindingFromMetric(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fail := MetricResult{Family: FamilyCompleteness, Object: "users", Column: "email", Value: 0.2, Threshold: 0.05, Severity: SeverityFail}
	f, raised := findingFromMetric("t1", "pg", fail, "null rate", now)
	if !raised {
		t.Fatal("SeverityFail must raise a finding")
	}
	if f.TenantID != "t1" || f.Object != "users" || f.Column != "email" || f.Family != FamilyCompleteness {
		t.Errorf("finding fields = %+v", f)
	}
	ok := MetricResult{Family: FamilyCompleteness, Object: "u", Column: "c", Severity: SeverityOK}
	if _, raised := findingFromMetric("t1", "pg", ok, "", now); raised {
		t.Error("SeverityOK must NOT raise a finding")
	}
}
