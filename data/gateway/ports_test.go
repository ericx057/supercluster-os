package gateway_test

import (
	"encoding/json"
	"reflect"
	"testing"

	gateway "github.com/ericx057/supercluster-dataplane/data/gateway"
)

var safeKeys = map[string]map[string]bool{
	"Metric": {
		"family": true,
		"column": true,
		"value":  true,
		"passed": true,
	},
	"Preview": {
		"tenant_id":        true,
		"source_id":        true,
		"object":           true,
		"sample_size":      true,
		"columns":          true,
		"quarantined_rows": true,
	},
	"ColumnChange": {
		"column":      true,
		"changed":     true,
		"quarantined": true,
	},
	"JobStatus": {
		"id":            true,
		"tenant":        true,
		"state":         true,
		"mode":          true,
		"chunks_total":  true,
		"chunks_done":   true,
		"applied":       true,
		"skipped_fresh": true,
		"unchanged":     true,
		"quarantined":   true,
		"sealed_root":   true,
		"halted":        true,
		"halt_code":     true,
		"quality_delta": true,
	},
	"MetricDelta": {
		"family": true,
		"column": true,
		"before": true,
		"after":  true,
	},
	"FederatedResult": {
		"records":     true,
		"row_count":   true,
		"sources":     true,
		"lineage_id":  true,
		"content_sha": true,
	},
	"FederatedRecord": {
		"fields": true,
	},
	"UnifiedSchema": {
		"sources": true,
	},
	"UnifiedSource": {
		"source":     true,
		"auth_state": true,
		"objects":    true,
		"fresh":      true,
	},
}

var _ gateway.Federator = (*fakeFed)(nil)

func TestFederatedRecord_FieldsAreStringMap(t *testing.T) {
	got := reflect.TypeOf(gateway.FederatedRecord{}.Fields).String()
	if got != "map[string]string" {
		t.Errorf("FederatedRecord.Fields = %s, want map[string]string (content discipline)", got)
	}
}

func assertTopLevelKeys(t *testing.T, dtoName string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("%s: json.Marshal failed: %v", dtoName, err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(b, &top); err != nil {
		t.Fatalf("%s: json.Unmarshal failed: %v", dtoName, err)
	}
	allowed := safeKeys[dtoName]
	for key := range top {
		if !allowed[key] {
			t.Errorf("%s: unexpected JSON key %q found — add it to the safeKeys allowlist only after confirming it carries no row values", dtoName, key)
		}
	}
}

func TestDTOContentDiscipline_KeyAllowlist(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "Metric",
			run: func(t *testing.T) {
				v := gateway.Metric{
					Family: "completeness",
					Column: "email",
					Value:  0.97,
					Passed: true,
				}
				assertTopLevelKeys(t, "Metric", v)
			},
		},
		{
			name: "Preview",
			run: func(t *testing.T) {
				v := gateway.Preview{
					TenantID:   "t1",
					SourceID:   "s1",
					Object:     "users",
					SampleSize: 500,
					Columns: []gateway.ColumnChange{
						{Column: "email", Changed: 3, Quarantined: 1},
					},
					QuarantinedRows: 12,
				}
				assertTopLevelKeys(t, "Preview", v)
			},
		},
		{
			name: "ColumnChange",
			run: func(t *testing.T) {
				v := gateway.ColumnChange{
					Column:      "phone",
					Changed:     7,
					Quarantined: 2,
				}
				assertTopLevelKeys(t, "ColumnChange", v)
			},
		},
		{
			name: "JobStatus",
			run: func(t *testing.T) {
				v := gateway.JobStatus{
					ID:           "j1",
					Tenant:       "acme",
					State:        "running",
					Mode:         "dry_run",
					ChunksTotal:  10,
					ChunksDone:   4,
					Applied:      200,
					SkippedFresh: 5,
					Unchanged:    90,
					Quarantined:  3,
					SealedRoot:   "abc123",
					Halted:       false,
					HaltCode:     "",
					QualityDelta: []gateway.MetricDelta{
						{Family: "validity", Column: "email", Before: 0.8, After: 0.95},
					},
				}
				assertTopLevelKeys(t, "JobStatus", v)
			},
		},
		{
			name: "MetricDelta",
			run: func(t *testing.T) {
				v := gateway.MetricDelta{
					Family: "validity",
					Column: "email",
					Before: 0.8,
					After:  0.95,
				}
				assertTopLevelKeys(t, "MetricDelta", v)
			},
		},
		{
			name: "FederatedResult",
			run: func(t *testing.T) {
				v := gateway.FederatedResult{
					Records:    []gateway.FederatedRecord{{Fields: map[string]string{"id": "1"}}},
					RowCount:   1,
					Sources:    []string{"zendesk", "gcal"},
					LineageID:  "lin-1",
					ContentSHA: "abc123",
				}
				assertTopLevelKeys(t, "FederatedResult", v)
			},
		},
		{
			name: "FederatedRecord",
			run: func(t *testing.T) {
				v := gateway.FederatedRecord{Fields: map[string]string{"email": "REDACTED"}}
				assertTopLevelKeys(t, "FederatedRecord", v)
			},
		},
		{
			name: "UnifiedSchema",
			run: func(t *testing.T) {
				v := gateway.UnifiedSchema{
					Sources: []gateway.UnifiedSource{
						{Source: "zendesk", AuthState: "ok", Objects: []string{"tickets"}, Fresh: true},
					},
				}
				assertTopLevelKeys(t, "UnifiedSchema", v)
			},
		},
		{
			name: "UnifiedSource",
			run: func(t *testing.T) {
				v := gateway.UnifiedSource{
					Source:    "gcal",
					AuthState: "ok",
					Objects:   []string{"events"},
					Fresh:     true,
				}
				assertTopLevelKeys(t, "UnifiedSource", v)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, tc.run)
	}
}
