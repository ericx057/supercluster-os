package quality

import "time"

type Finding struct {
	TenantID  string       `json:"tenant_id"`
	SourceID  string       `json:"source_id"`
	Object    string       `json:"object"`
	Column    string       `json:"column"`
	Family    MetricFamily `json:"family"`
	Value     float64      `json:"value"`
	Threshold float64      `json:"threshold"`
	Label     string       `json:"label,omitempty"`
	Estimated bool         `json:"estimated"`
	RaisedAt  time.Time    `json:"raised_at"`
}

func findingFromMetric(tenant, source string, m MetricResult, label string, now time.Time) (Finding, bool) {
	if m.Severity != SeverityFail {
		return Finding{}, false
	}
	return Finding{
		TenantID: tenant, SourceID: source, Object: m.Object, Column: m.Column,
		Family: m.Family, Value: m.Value, Threshold: m.Threshold,
		Label: label, Estimated: m.Estimated, RaisedAt: now,
	}, true
}
