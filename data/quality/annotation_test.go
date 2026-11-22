package quality

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAnnotationCarriesNoRawValues(t *testing.T) {
	m := MetricResult{Family: FamilyCompleteness, Object: "users", Column: "email", Value: 0.1, Threshold: 0.05}
	a := annotationFromMetric("t1", "pg", m, 7, time.Unix(1700000000, 0))
	if a.RulesetVersion != 7 || a.Column != "email" || a.Family != FamilyCompleteness {
		t.Fatalf("annotation = %+v", a)
	}
	b, _ := json.Marshal(a)
	for _, banned := range []string{"raw", "sample_value", "example"} {
		if strings.Contains(string(b), banned) {
			t.Errorf("annotation JSON leaked %q: %s", banned, b)
		}
	}
}

func TestMemAnnotationStore(t *testing.T) {
	s := NewMemAnnotationStore()
	ctx := context.Background()
	_ = s.Put(ctx, Annotation{TenantID: "t1", SourceID: "pg", Object: "users", Column: "email", Family: FamilyCompleteness})
	_ = s.Put(ctx, Annotation{TenantID: "t1", SourceID: "pg", Object: "orders", Column: "id", Family: FamilyUniqueness})
	got, err := s.List(ctx, "t1", "users")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Column != "email" {
		t.Errorf("list(users) = %+v", got)
	}
}

func TestMemAnnotationStorePutRejectsMissingFields(t *testing.T) {
	s := NewMemAnnotationStore()
	ctx := context.Background()
	err := s.Put(ctx, Annotation{Object: "users"})
	if err == nil {
		t.Fatal("missing tenant: Put() = nil, want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Errorf("want INVALID_QUERY, got %v", err)
	}
	if s.Put(ctx, Annotation{TenantID: "t1"}) == nil {
		t.Fatal("missing object: Put() = nil, want error")
	}
}
