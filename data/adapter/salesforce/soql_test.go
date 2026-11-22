package salesforce

import (
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func eqLeaf(field string, v core.FilterValue) core.FilterNode {
	return core.FilterNode{Op: core.FilterOpEq, Field: field, Values: []core.FilterValue{v}}
}

func TestBuildSOQL_NoFilter(t *testing.T) {
	got, err := buildSOQL("Account", core.Query{})
	if err != nil {
		t.Fatal(err)
	}
	if got != "SELECT FIELDS(ALL) FROM Account LIMIT 200" {
		t.Fatalf("soql=%q", got)
	}
}

func TestBuildSOQL_EqStringBackslashEscaped(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: eqLeaf("Name", core.NewStringFilterValue("O'Brien"))}}
	got, err := buildSOQL("Account", q)
	if err != nil {
		t.Fatal(err)
	}
	want := `SELECT FIELDS(ALL) FROM Account WHERE Name = 'O\'Brien' LIMIT 200`
	if got != want {
		t.Fatalf("soql=%q want %q", got, want)
	}
}

func TestBuildSOQL_BackslashEscaped(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: eqLeaf("Name", core.NewStringFilterValue(`a\b`))}}
	got, _ := buildSOQL("Account", q)
	if !strings.Contains(got, `Name = 'a\\b'`) {
		t.Fatalf("soql=%q", got)
	}
}

func TestBuildSOQL_AndConjunction(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
		eqLeaf("Name", core.NewStringFilterValue("Acme")),
		eqLeaf("Industry", core.NewStringFilterValue("Tech")),
	}}
	got, _ := buildSOQL("Account", core.Query{Filter: core.FilterDoc{Root: root}})
	if got != `SELECT FIELDS(ALL) FROM Account WHERE Name = 'Acme' AND Industry = 'Tech' LIMIT 200` {
		t.Fatalf("soql=%q", got)
	}
}

func TestBuildSOQL_BoolAndInt(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
		eqLeaf("IsActive", core.NewBoolFilterValue(true)),
		eqLeaf("Cnt", core.NewInt64FilterValue(5)),
	}}
	got, _ := buildSOQL("Account", core.Query{Filter: core.FilterDoc{Root: root}})
	if !strings.Contains(got, "IsActive = true") || !strings.Contains(got, "Cnt = 5") {
		t.Fatalf("soql=%q", got)
	}
}

func TestBuildSOQL_FloatLiteral(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: eqLeaf("Score", core.NewFloat64FilterValue(1.5))}}
	got, _ := buildSOQL("Account", q)
	if !strings.Contains(got, "Score = 1.5") {
		t.Fatalf("soql=%q", got)
	}
}

func TestBuildSOQL_DropsEqLeafWithNoValues(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpEq, Field: "Name"}
	got, _ := buildSOQL("Account", core.Query{Filter: core.FilterDoc{Root: root}})
	if strings.Contains(got, "WHERE") {
		t.Fatalf("eq leaf with no values must be dropped: %q", got)
	}
}

func TestBuildSOQL_DropsNonEqLeaf(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpNe, Field: "Name", Values: []core.FilterValue{core.NewStringFilterValue("Acme")}}}}
	got, _ := buildSOQL("Account", q)
	if strings.Contains(got, "WHERE") {
		t.Fatalf("non-eq op must be dropped: %q", got)
	}
}

func TestBuildSOQL_DropsOrSubtree(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpOr, Children: []core.FilterNode{eqLeaf("Name", core.NewStringFilterValue("Acme"))}}
	got, _ := buildSOQL("Account", core.Query{Filter: core.FilterDoc{Root: root}})
	if strings.Contains(got, "WHERE") {
		t.Fatalf("OR subtree must be dropped: %q", got)
	}
}

func TestBuildSOQL_DropsNullAndUnsupported(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
		eqLeaf("A", core.NewNullFilterValue()),
		eqLeaf("B", core.NewBytesFilterValue([]byte{1, 2})),
	}}
	got, _ := buildSOQL("Account", core.Query{Filter: core.FilterDoc{Root: root}})
	if strings.Contains(got, "WHERE") {
		t.Fatalf("null/bytes leaves must be dropped: %q", got)
	}
}

func TestBuildSOQL_RejectsBadObject(t *testing.T) {
	if _, err := buildSOQL("Account; DROP", core.Query{}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestBuildSOQL_RejectsBadFieldInChild(t *testing.T) {
	root := core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{eqLeaf("Bad Field", core.NewStringFilterValue("x"))}}
	if _, err := buildSOQL("Account", core.Query{Filter: core.FilterDoc{Root: root}}); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestBuildSOQL_RejectsBadField(t *testing.T) {
	q := core.Query{Filter: core.FilterDoc{Root: eqLeaf("Name OR 1=1", core.NewStringFilterValue("x"))}}
	if _, err := buildSOQL("Account", q); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestBuildSOQL_LimitClamp(t *testing.T) {
	got, _ := buildSOQL("Account", core.Query{Limit: 5000})
	if !strings.HasSuffix(got, "LIMIT 200") {
		t.Fatalf("clamp: %q", got)
	}
	got2, _ := buildSOQL("Account", core.Query{Limit: 50})
	if !strings.HasSuffix(got2, "LIMIT 50") {
		t.Fatalf("limit: %q", got2)
	}
}
