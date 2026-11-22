package federation

import (
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

func kv(pairs ...string) result.Row {
	if len(pairs)%2 != 0 {
		panic("kv: odd pair count")
	}
	var r result.Row
	for i := 0; i < len(pairs); i += 2 {
		r.Columns = append(r.Columns, result.Column{
			Name:  pairs[i],
			Kind:  result.KindString,
			Value: result.Value{StringVal: pairs[i+1]},
		})
	}
	return r
}

func rows(t *testing.T, rs ...result.Row) []result.Row {
	t.Helper()
	return rs
}

func custLink() catalog.EntityLink {
	return catalog.EntityLink{Name: "customer", LeftSource: "zendesk", LeftField: "cust_id", RightSource: "gcalendar", RightField: "cust_id"}
}

func TestMerge_HashEquiJoinOnDeclaredKey(t *testing.T) {
	left := legRows{Source: "zendesk", Rows: rows(t, kv("cust_id", "1", "id", "t1"), kv("cust_id", "2", "id", "t2"))}
	right := legRows{Source: "gcalendar", Rows: rows(t, kv("cust_id", "1", "ev", "e1"))}
	recs, sha, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 100000)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Fields["id"] != "t1" || recs[0].Fields["gcalendar__ev"] != "e1" {
		t.Fatalf("join wrong: %+v", recs)
	}
	if sha == "" {
		t.Fatal("merged content sha required (audit payload)")
	}
}

func TestMerge_UnionWithoutLinks(t *testing.T) {
	a := legRows{Source: "zendesk", Rows: rows(t, kv("id", "t1"), kv("id", "t2"))}
	b := legRows{Source: "gcalendar", Rows: rows(t, kv("ev", "e1"))}
	recs, sha, err := merge([]legRows{a, b}, nil, 100000)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("union must concatenate: want 3, got %d", len(recs))
	}
	if sha == "" {
		t.Fatal("sha required")
	}
}

func TestMerge_JoinExceedingMaxRowsFailsClosed(t *testing.T) {
	left := legRows{Source: "zendesk", Rows: rows(t, kv("cust_id", "1", "id", "t1"), kv("cust_id", "1", "id", "t2"))}
	right := legRows{Source: "gcalendar", Rows: rows(t, kv("cust_id", "1", "ev", "e1"), kv("cust_id", "1", "ev", "e2"))}
	_, _, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 3)
	wantCode(t, err, core.RESULT_TOO_LARGE)
}

func TestMerge_FailClosedShapes(t *testing.T) {
	l := legRows{Source: "zendesk", Rows: rows(t, kv("cust_id", "1"))}
	r := legRows{Source: "gcalendar", Rows: rows(t, kv("cust_id", "1"))}
	selfLink := custLink()
	selfLink.RightSource = "zendesk"
	for _, tc := range []struct {
		name  string
		legs  []legRows
		links []catalog.EntityLink
		max   int
		want  core.ErrorCode
	}{
		{"bound unset", []legRows{l}, nil, 0, core.INVALID_QUERY},
		{"union exceeds bound", []legRows{l, r}, nil, 1, core.RESULT_TOO_LARGE},
		{"multi-link unsupported", []legRows{l, r}, []catalog.EntityLink{custLink(), custLink()}, 10, core.INVALID_QUERY},
		{"leg outside link", []legRows{l, r, {Source: "stray"}}, []catalog.EntityLink{custLink()}, 10, core.INVALID_QUERY},
		{"link leg missing", []legRows{l}, []catalog.EntityLink{custLink()}, 10, core.INVALID_QUERY},
		{"self join", []legRows{l}, []catalog.EntityLink{selfLink}, 10, core.INVALID_QUERY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := merge(tc.legs, tc.links, tc.max)
			wantCode(t, err, tc.want)
		})
	}
}

func TestMerge_NullAndMissingKeys(t *testing.T) {
	nullNote := result.Row{Columns: []result.Column{
		{Name: "cust_id", Kind: result.KindString, Value: result.Value{StringVal: "1"}},
		{Name: "note", Kind: result.KindString, Value: result.Value{IsNull: true}},
	}}
	left := legRows{Source: "zendesk", Rows: rows(t, kv("cust_id", "1", "id", "t1"), kv("id", "t9"))}
	right := legRows{Source: "gcalendar", Rows: []result.Row{nullNote}}
	recs, _, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 1 || recs[0].Fields["id"] != "t1" {
		t.Fatalf("want only the keyed row joined, got %+v", recs)
	}
	if _, ok := recs[0].Fields["note"]; ok {
		t.Fatal("null column must be omitted, not rendered")
	}
	urecs, _, err := merge([]legRows{right}, nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := urecs[0].Fields["note"]; ok {
		t.Fatal("null column must be omitted in union records")
	}
}

func TestRenderValue_Kinds(t *testing.T) {
	when := time.Date(2026, 7, 2, 3, 4, 5, 0, time.UTC)
	for _, tc := range []struct {
		col  result.Column
		want string
	}{
		{result.Column{Kind: result.KindString, Value: result.Value{StringVal: "s"}}, "s"},
		{result.Column{Kind: result.KindInt64, Value: result.Value{Int64Val: -7}}, "-7"},
		{result.Column{Kind: result.KindFloat64, Value: result.Value{Float64Val: 2.5}}, "2.5"},
		{result.Column{Kind: result.KindBool, Value: result.Value{BoolVal: true}}, "true"},
		{result.Column{Kind: result.KindBytes, Value: result.Value{BytesVal: []byte("b")}}, "b"},
		{result.Column{Kind: result.KindTime, Value: result.Value{TimeVal: when}}, "2026-07-02T03:04:05Z"},
	} {
		if got := renderValue(tc.col); got != tc.want {
			t.Fatalf("kind %v: want %q, got %q", tc.col.Kind, tc.want, got)
		}
	}
}

func TestMerge_DeterministicSHA(t *testing.T) {
	left := legRows{Source: "zendesk", Rows: rows(t, kv("cust_id", "1", "id", "t1"), kv("cust_id", "2", "id", "t2"))}
	right := legRows{Source: "gcalendar", Rows: rows(t, kv("cust_id", "1", "ev", "e1"), kv("cust_id", "2", "ev", "e2"))}
	link := []catalog.EntityLink{custLink()}

	_, want, err := merge([]legRows{left, right}, link, 100000)
	if err != nil {
		t.Fatal(err)
	}
	_, rev, err := merge([]legRows{right, left}, link, 100000)
	if err != nil {
		t.Fatal(err)
	}
	if rev != want {
		t.Fatalf("sha must be leg-order independent: %s vs %s", rev, want)
	}
	for i := 0; i < 3; i++ {
		_, got, err := merge([]legRows{left, right}, link, 100000)
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("run %d: sha drifted: %s vs %s", i, got, want)
		}
	}
}

func TestMerge_RefusesAPrefixedNameTheLeftLegAlreadyCarries(t *testing.T) {
	left := legRows{Source: "zendesk", Rows: []result.Row{{Columns: []result.Column{
		{Name: "cust_id", Kind: result.KindString, Value: result.Value{StringVal: "1"}},
		{Name: "amount", Kind: result.KindString, Value: result.Value{StringVal: "10"}},
		{Name: "gcalendar__amount", Kind: result.KindString, Value: result.Value{StringVal: "999"}},
	}}}}
	right := legRows{Source: "gcalendar", Rows: []result.Row{{Columns: []result.Column{
		{Name: "cust_id", Kind: result.KindString, Value: result.Value{StringVal: "1"}},
		{Name: "amount", Kind: result.KindString, Value: result.Value{StringVal: "7"}},
	}}}}

	_, _, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 10)
	wantCode(t, err, core.INVALID_QUERY)
	if !strings.Contains(err.Error(), "gcalendar__amount") {
		t.Fatalf("the refusal must name the colliding column, got %v", err)
	}
	for _, v := range []string{"999", "10", "7"} {
		if strings.Contains(err.Error(), v) {
			t.Fatalf("the refusal leaked a row value %q: %v", v, err)
		}
	}
}

func TestMerge_OrdinaryCollisionStillPrefixes(t *testing.T) {
	left := legRows{Source: "zendesk", Rows: []result.Row{{Columns: []result.Column{
		{Name: "cust_id", Kind: result.KindString, Value: result.Value{StringVal: "1"}},
		{Name: "amount", Kind: result.KindString, Value: result.Value{StringVal: "10"}},
	}}}}
	right := legRows{Source: "gcalendar", Rows: []result.Row{{Columns: []result.Column{
		{Name: "cust_id", Kind: result.KindString, Value: result.Value{StringVal: "1"}},
		{Name: "amount", Kind: result.KindString, Value: result.Value{StringVal: "7"}},
	}}}}

	recs, _, err := merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 10)
	if err != nil {
		t.Fatalf("an ordinary collision must still join: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("want 1 joined record, got %d", len(recs))
	}
	if got := recs[0].Fields["amount"]; got != "10" {
		t.Fatalf("the left leg keeps the bare name, got %q", got)
	}
	if got := recs[0].Fields["gcalendar__amount"]; got != "7" {
		t.Fatalf("the right leg lands under the prefix, got %q", got)
	}
}

func TestMerge_UnionRowsCarryTheirOrigin(t *testing.T) {
	orders := legRows{Source: "pg", Object: "orders", Rows: rows(t, kv("id", "1", "amount", "10", "status", "open"))}
	invoices := legRows{Source: "pg", Object: "invoices", Rows: rows(t,
		kv("id", "1", "amount", "10", "status", "open"), kv("id", "2", "amount", "99", "status", "paid"))}
	recs, sha, err := merge([]legRows{orders, invoices}, nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	got := map[RecordOrigin]int{}
	for _, r := range recs {
		got[r.Origin]++
	}
	if got[RecordOrigin{Source: "pg", Object: "orders"}] != 1 || got[RecordOrigin{Source: "pg", Object: "invoices"}] != 2 {
		t.Fatalf("origins = %v", got)
	}
	_, rev, err := merge([]legRows{invoices, orders}, nil, 100)
	if err != nil || rev != sha {
		t.Fatalf("sha must be leg-order independent: %s vs %s (%v)", rev, sha, err)
	}
	swapped := []legRows{{Source: "pg", Object: "orders", Rows: invoices.Rows}, {Source: "pg", Object: "invoices", Rows: orders.Rows}}
	if _, other, _ := merge(swapped, nil, 100); other == sha {
		t.Fatal("sha must bind each row's origin")
	}
}

func TestMerge_SingleTargetAndJoinCarryNoOrigin(t *testing.T) {
	one := legRows{Source: "pg", Object: "orders", Rows: rows(t, kv("id", "1"))}
	recs, sha, err := merge([]legRows{one}, nil, 100)
	if err != nil || recs[0].Origin != (RecordOrigin{}) {
		t.Fatalf("single target: %+v %v", recs, err)
	}
	if _, bare, _ := canonicalize([]FederatedRecord{{Fields: map[string]string{"id": "1"}}}); bare != sha {
		t.Fatal("single-target sha must be unchanged")
	}
	left := legRows{Source: "zendesk", Object: "t", Rows: rows(t, kv("cust_id", "1"))}
	right := legRows{Source: "gcalendar", Object: "e", Rows: rows(t, kv("cust_id", "1"))}
	recs, _, err = merge([]legRows{left, right}, []catalog.EntityLink{custLink()}, 100)
	if err != nil || len(recs) != 1 || recs[0].Origin != (RecordOrigin{}) {
		t.Fatalf("join: %+v %v", recs, err)
	}
}
