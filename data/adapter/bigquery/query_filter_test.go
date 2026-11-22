package bigquery

import (
	"errors"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func tenantFilter() core.FilterDoc {
	return core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue("acme")},
	}}
}

func TestToBaseQueryCompilesStructuredFilter(t *testing.T) {
	bq, err := toBaseQuery(core.Query{Target: "accounts", Projection: []string{"id"}, Filter: tenantFilter(), Limit: 5})
	if err != nil {
		t.Fatalf("toBaseQuery: %v", err)
	}
	if want := "SELECT `id` FROM `accounts` WHERE `tenant_id` = ? LIMIT ?"; bq.SQL != want {
		t.Errorf("SQL = %q, want %q", bq.SQL, want)
	}
	var got []any
	for _, p := range bq.Parameters {
		if p.Name != "" {
			t.Errorf("param name = %q, want positional", p.Name)
		}
		got = append(got, p.Value)
	}
	if want := []any{"acme", int64(5)}; !reflect.DeepEqual(got, want) {
		t.Errorf("params = %#v, want %#v", got, want)
	}
}

func TestToBaseQueryRefusesFilterWithPrerenderedSQL(t *testing.T) {
	_, err := toBaseQuery(core.Query{Target: "accounts", Cursor: "SELECT * FROM accounts", Filter: tenantFilter()})
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY", err)
	}
}

func TestToBaseQueryRegexUsesRegexpContains(t *testing.T) {
	bq, err := toBaseQuery(core.Query{Target: "t", Filter: core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpRegex, Field: "email", Values: []core.FilterValue{core.NewStringFilterValue("@x")},
	}}})
	if err != nil {
		t.Fatalf("toBaseQuery: %v", err)
	}
	if want := "SELECT * FROM `t` WHERE REGEXP_CONTAINS(`email`, ?)"; bq.SQL != want {
		t.Errorf("SQL = %q, want %q", bq.SQL, want)
	}
}
