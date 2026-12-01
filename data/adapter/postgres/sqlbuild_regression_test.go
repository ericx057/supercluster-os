package postgres

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestBuildMutationSQL_RejectsEmptyJunctionConditions(t *testing.T) {
	emptyAnd := core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd}}
	if _, _, err := BuildMutateSQL(core.Mutation{
		Verb:       core.MutationVerbDelete,
		Target:     "users",
		Conditions: emptyAnd,
	}); err == nil {
		t.Fatal("expected DELETE with empty AND condition to be rejected")
	}

	fv := core.NewStringFilterValue("x")
	if _, _, err := BuildMutateSQL(core.Mutation{
		Verb:       core.MutationVerbUpdate,
		Target:     "users",
		Record:     map[string]core.FilterValue{"name": fv},
		Conditions: emptyAnd,
	}); err == nil {
		t.Fatal("expected UPDATE with empty AND condition to be rejected")
	}
}
