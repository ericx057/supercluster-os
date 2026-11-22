package quality

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNoRawValuesInEmittedArtifacts(t *testing.T) {
	const sentinel = 424242.0
	src := &fakeSource{mode: ModePushdown, aggs: []ColumnAgg{
		{Column: "ssn", TotalRows: 100, HasNumeric: true, Min: sentinel, Max: sentinel},
	}}
	store := NewMemAnnotationStore()
	q := NewFindingsQueue()
	svc, _ := NewService(NewEngine(), allowGate{}, fakePin{"pg": "us-east-1"}, store, q)

	res, err := svc.Profile(context.Background(), ProfileRequest{
		TenantID: "t1", SourceID: "pg", Region: "us-east-1", Source: src,
		Spec:      ProfileSpec{Object: "people", Columns: []ColumnSpec{{Name: "ssn"}}},
		Redaction: map[string]core.RedactionRule{"ssn": core.RedactionHash},
	})
	if err != nil {
		t.Fatal(err)
	}
	anns, err := store.List(context.Background(), "t1", "people")
	if err != nil {
		t.Fatalf("list annotations: %v", err)
	}
	b, _ := json.Marshal(anns)
	if strings.Contains(string(b), "424242") {
		t.Errorf("redacted column leaked raw min/max into annotations: %s", b)
	}
	for _, m := range res.Metrics {
		for k, v := range m.Detail {
			if strings.Contains(fmt.Sprintf("%v", v), "424242") {
				t.Errorf("redacted column leaked raw value into MetricResult.Detail[%q]: %v", k, v)
			}
		}
	}
}
