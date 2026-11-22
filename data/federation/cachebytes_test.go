package federation

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/federation/cache"
)

func TestFlightResultSizeGrowsWithRowsAndGroups(t *testing.T) {
	big := strings.Repeat("x", 1000)
	rows := flightResult{recs: []FederatedRecord{{Fields: map[string]string{"a": big}}, {Fields: map[string]string{"a": big}}}}
	if got := rows.size(); got < 2000 {
		t.Fatalf("two 1000-byte rows estimated at %d bytes", got)
	}
	agg := flightResult{agg: &AggregateResult{Groups: []AggGroup{{Keys: []AggValue{{Text: big}}, Metrics: []AggValue{{Text: big}}}}}}
	if got := agg.size(); got < 2000 {
		t.Fatalf("one group with 2000 bytes of text estimated at %d bytes", got)
	}
	if (flightResult{}).size() != 0 {
		t.Fatal("an empty result must estimate to 0")
	}
}

func TestFederator_OversizedResultIsNotCached(t *testing.T) {
	f, backend, _ := cachedFixture(t)
	const rows = cache.MaxEntryBytes/450 + 1
	status := strings.Repeat("x", 200)
	backend.rows = make([][]any, rows)
	for i := range backend.rows {
		backend.rows[i] = []any{"1", "t1", status}
	}
	for i := 0; i < 2; i++ {
		if _, err := f.Query(context.Background(), ticketAgent("agent-A"), ticketQuery); err != nil {
			t.Fatal(err)
		}
	}
	if n := backend.Calls(); n != 2 {
		t.Fatalf("backend calls = %d, want 2 (an oversized result must not be cached)", n)
	}
	if f.cache.Len() != 0 {
		t.Fatalf("cache holds %d entries, want 0", f.cache.Len())
	}
}
