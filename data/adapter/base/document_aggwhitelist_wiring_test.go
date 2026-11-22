package base_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNewDocumentAdapter_DefaultsToDefaultWhitelist(t *testing.T) {
	t.Parallel()
	da := newDocForTest(t, &fakeDocDriver{})
	w := da.AggregationWhitelist()
	if w == nil {
		t.Fatal("AggregationWhitelist() returned nil with default constructor")
	}
	canonical := []core.AggregationOp{
		core.AggregationOpMatch,
		core.AggregationOpProject,
		core.AggregationOpGroup,
		core.AggregationOpSort,
		core.AggregationOpLimit,
		core.AggregationOpSkip,
		core.AggregationOpUnwind,
		core.AggregationOpAddFields,
		core.AggregationOpCount,
	}
	for _, op := range canonical {
		if !w.Allows(op) {
			t.Errorf("default whitelist missing canonical op %q", op)
		}
	}
}

func TestNewDocumentAdapter_HonorsWithDocAggregationWhitelist(t *testing.T) {
	t.Parallel()
	narrow := base.NewAggregationWhitelist(core.AggregationOpMatch)
	da := newDocForTest(t, &fakeDocDriver{}, base.WithDocAggregationWhitelist(narrow))
	w := da.AggregationWhitelist()
	if w == nil {
		t.Fatal("AggregationWhitelist() returned nil after WithDocAggregationWhitelist")
	}
	if !w.Allows(core.AggregationOpMatch) {
		t.Error("narrow whitelist missing Match")
	}
	denied := []core.AggregationOp{
		core.AggregationOpProject,
		core.AggregationOpGroup,
		core.AggregationOpSort,
		core.AggregationOpLimit,
		core.AggregationOpSkip,
		core.AggregationOpUnwind,
		core.AggregationOpAddFields,
		core.AggregationOpCount,
	}
	for _, op := range denied {
		if w.Allows(op) {
			t.Errorf("narrow whitelist erroneously allows %q", op)
		}
	}
}
