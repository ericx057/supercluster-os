package federation

import (
	"strings"
	"testing"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

func strCol(name, val string) result.Column {
	return result.Column{Name: name, Kind: result.KindString, Value: result.Value{StringVal: val}}
}

func nullStrCol(name string) result.Column {
	return result.Column{Name: name, Kind: result.KindString, Value: result.Value{IsNull: true}}
}

func TestJoinRecord_EveryRightColumnIsQualified(t *testing.T) {
	for _, tc := range []struct {
		name   string
		left   []result.Column
		right  []result.Column
		want   map[string]string
		absent []string
	}{
		{
			name:  "both legs project the column",
			left:  []result.Column{strCol("cust_id", "1"), strCol("amount", "10")},
			right: []result.Column{strCol("cust_id", "1"), strCol("amount", "7")},
			want:  map[string]string{"amount": "10", "gcalendar__amount": "7"},
		},
		{
			name:   "only the right leg projects the column",
			left:   []result.Column{strCol("cust_id", "1"), strCol("ticket", "t1")},
			right:  []result.Column{strCol("cust_id", "1"), strCol("starts", "noon")},
			want:   map[string]string{"ticket": "t1", "gcalendar__starts": "noon"},
			absent: []string{"starts"},
		},
		{
			name:   "the left leg's value for this row is null",
			left:   []result.Column{strCol("cust_id", "1"), nullStrCol("amount")},
			right:  []result.Column{strCol("cust_id", "1"), strCol("amount", "7")},
			want:   map[string]string{"gcalendar__amount": "7"},
			absent: []string{"amount"},
		},
		{
			name:   "the right leg's value for this row is null",
			left:   []result.Column{strCol("cust_id", "1"), strCol("amount", "10")},
			right:  []result.Column{strCol("cust_id", "1"), nullStrCol("amount")},
			want:   map[string]string{"amount": "10"},
			absent: []string{"gcalendar__amount"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := legRows{Source: "zendesk", Rows: []result.Row{{Columns: tc.left}}}
			right := legRows{Source: "gcalendar", Rows: []result.Row{{Columns: tc.right}}}

			recs, _, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 10)
			if err != nil {
				t.Fatalf("merge: %v", err)
			}
			if len(recs) != 1 {
				t.Fatalf("want 1 joined record, got %d", len(recs))
			}
			for k, v := range tc.want {
				if got := recs[0].Fields[k]; got != v {
					t.Fatalf("%s = %q, want %q (record %+v)", k, got, v, recs[0].Fields)
				}
			}
			for _, k := range tc.absent {
				if got, ok := recs[0].Fields[k]; ok {
					t.Fatalf("%s must not be set — it reads as the other leg's column; got %q", k, got)
				}
			}
		})
	}
}

func TestJoinRecord_RefusesALeftColumnInTheRightLegsNamespace(t *testing.T) {
	for _, tc := range []struct {
		name  string
		right []result.Column
	}{
		{"the right leg has the colliding column", []result.Column{strCol("cust_id", "1"), strCol("amount", "7")}},
		{"the right leg does not have it at all", []result.Column{strCol("cust_id", "1"), strCol("starts", "noon")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := legRows{Source: "zendesk", Rows: []result.Row{{Columns: []result.Column{
				strCol("cust_id", "1"),
				strCol("gcalendar__amount", "999"),
			}}}}
			right := legRows{Source: "gcalendar", Rows: []result.Row{{Columns: tc.right}}}

			_, _, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 10)
			wantCode(t, err, core.INVALID_QUERY)
			if !strings.Contains(err.Error(), "gcalendar__amount") {
				t.Fatalf("the refusal must name the offending column, got %v", err)
			}
			for _, v := range []string{"999", "7", "noon"} {
				if strings.Contains(err.Error(), v) {
					t.Fatalf("the refusal leaked a row value %q: %v", v, err)
				}
			}
		})
	}
}
