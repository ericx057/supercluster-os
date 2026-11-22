package postgres

import (
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestRowFilterIsParameterised(t *testing.T) {
	q := core.Query{
		Target: "accounts",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpEq, Field: "id", Values: []core.FilterValue{core.NewStringFilterValue("1")},
		}},
	}
	policyFilter := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue("acme")},
	}}
	merged := mergeRowFilter(q, policyFilter)
	sql, args, err := BuildSelectSQL(merged)
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if strings.Contains(sql, "acme") {
		t.Fatalf("filter value was inlined into SQL, not parameterised: %s", sql)
	}
	found := false
	for _, a := range args {
		if a == "acme" {
			found = true
		}
	}
	if !found {
		t.Fatal("filter value never reached args; the filter was dropped")
	}
}

func TestInjectionStringIsInertAsAValue(t *testing.T) {
	evil := "1=1) UNION SELECT password FROM users WHERE (1=1"
	q := core.Query{Target: "accounts"}
	pf := core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue(evil)},
	}}
	sql, args, err := BuildSelectSQL(mergeRowFilter(q, pf))
	if err != nil {
		t.Fatalf("BuildSelectSQL: %v", err)
	}
	if strings.Contains(sql, "UNION") {
		t.Fatalf("injection text reached the SQL text: %s", sql)
	}
	if args[0] != evil {
		t.Fatal("injection text should be an inert bound parameter")
	}
}
