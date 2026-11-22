package policy

import (
	"context"
	"testing"
)

func TestDecisionCacheIsTenantScoped(t *testing.T) {
	p := Policy{
		Agents: map[string]AgentPolicy{
			"analyst": {
				Sources: map[string]SourcePolicy{
					"warehouse": {
						Operations: []OperationRule{{
							Verb:    VerbRead,
							Tables:  []string{"users"},
							Columns: &ColumnScope{Include: []string{"age"}},
						}},
					},
				},
			},
		},
	}
	bundle := NewBundleFromPolicy("tenant-a", p, []byte("raw"), "v1")
	cache := NewMemoryDecisionCache()
	eng, err := NewEngine(bundle, WithDecisionCache(cache))
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	op := Operation{
		Verb:    VerbRead,
		Source:  "warehouse",
		Table:   "users",
		Columns: []string{"age"},
	}
	first, err := eng.Evaluate(context.Background(), op, Caller{Role: "analyst", TenantID: "tenant-a"})
	if err != nil {
		t.Fatalf("Evaluate(tenant-a): %v", err)
	}
	if first.Outcome != OutcomeAllow {
		t.Fatalf("tenant-a outcome = %v, want ALLOW", first.Outcome)
	}

	keyA := op.ShapeHash() + "|tenant-a|analyst|" + bundle.Version
	if _, ok := cache.Get(keyA); !ok {
		t.Fatalf("cache miss for tenant-scoped key %q; key is not tenant-scoped", keyA)
	}
	keyB := op.ShapeHash() + "|tenant-b|analyst|" + bundle.Version
	if _, ok := cache.Get(keyB); ok {
		t.Fatalf("tenant-b hit tenant-a's cache entry")
	}
}
