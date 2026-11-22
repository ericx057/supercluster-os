package base_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNewAggregationWhitelist_Dedupes(t *testing.T) {
	t.Parallel()
	w := base.NewAggregationWhitelist(
		core.AggregationOpMatch,
		core.AggregationOpMatch,
		core.AggregationOpSort,
	)
	if w == nil {
		t.Fatal("NewAggregationWhitelist returned nil")
	}
	if !w.Allows(core.AggregationOpMatch) {
		t.Error("Match not in whitelist after duplicate supply")
	}
	if !w.Allows(core.AggregationOpSort) {
		t.Error("Sort not in whitelist")
	}
	if w.Allows(core.AggregationOpGroup) {
		t.Error("Group erroneously allowed (not supplied)")
	}
}

func TestNewAggregationWhitelist_RejectsUnspecified(t *testing.T) {
	t.Parallel()
	w := base.NewAggregationWhitelist(
		core.AggregationOpUnspecified,
		core.AggregationOpMatch,
	)
	if w == nil {
		t.Fatal("NewAggregationWhitelist returned nil")
	}
	if w.Allows(core.AggregationOpUnspecified) {
		t.Error("Unspecified must NEVER be allowed, even if supplied")
	}
	if !w.Allows(core.AggregationOpMatch) {
		t.Error("Match should still be allowed alongside an Unspecified entry")
	}
}

func TestDefaultAggregationWhitelist_CoversCanonicalOps(t *testing.T) {
	t.Parallel()
	w := base.DefaultAggregationWhitelist()
	if w == nil {
		t.Fatal("DefaultAggregationWhitelist returned nil")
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
	if w.Allows(core.AggregationOpUnspecified) {
		t.Error("default whitelist must NOT allow Unspecified")
	}
}

func TestWhitelist_Allows_NilReceiver(t *testing.T) {
	t.Parallel()
	var w *base.AggregationWhitelist
	if w.Allows(core.AggregationOpMatch) {
		t.Error("nil whitelist must deny Match")
	}
	if w.Allows(core.AggregationOpUnspecified) {
		t.Error("nil whitelist must deny Unspecified")
	}
}

func TestWhitelist_Check_AllAllowed_Nil(t *testing.T) {
	t.Parallel()
	w := base.NewAggregationWhitelist(
		core.AggregationOpMatch,
		core.AggregationOpSort,
		core.AggregationOpLimit,
	)
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpMatch},
			{Op: core.AggregationOpSort},
			{Op: core.AggregationOpLimit},
		},
	}
	if err := w.Check(agg); err != nil {
		t.Fatalf("Check returned err for all-allowed pipeline: %v", err)
	}
}

func TestWhitelist_Check_FirstBlocked_Error(t *testing.T) {
	t.Parallel()
	w := base.NewAggregationWhitelist(
		core.AggregationOpMatch,
		core.AggregationOpSort,
	)
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpMatch},
			{Op: core.AggregationOpGroup},
			{Op: core.AggregationOpSort},
		},
	}
	err := w.Check(agg)
	if err == nil {
		t.Fatal("Check returned nil for pipeline with disallowed stage")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("err code = %v, want PERMISSION_DENIED", ce.Code)
	}
	if !strings.Contains(ce.Message, core.AggregationOpGroup.String()) {
		t.Errorf("err message %q does not mention offending op %q", ce.Message, core.AggregationOpGroup.String())
	}
}

func TestWhitelist_Check_NilReceiver_DeniesAll(t *testing.T) {
	t.Parallel()
	var w *base.AggregationWhitelist
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpMatch},
		},
	}
	err := w.Check(agg)
	if err == nil {
		t.Fatal("nil whitelist did not deny non-empty pipeline")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("err code = %v, want PERMISSION_DENIED", ce.Code)
	}
}

func TestWhitelist_Check_EmptyPipeline_Nil(t *testing.T) {
	t.Parallel()
	w := base.NewAggregationWhitelist(core.AggregationOpMatch)
	agg := core.Aggregation{Stages: nil}
	if err := w.Check(agg); err != nil {
		t.Fatalf("empty pipeline returned err: %v", err)
	}
}

func TestWhitelist_Check_UnspecifiedStage_Blocked(t *testing.T) {
	t.Parallel()
	w := base.DefaultAggregationWhitelist()
	agg := core.Aggregation{
		Stages: []core.AggregationStage{
			{Op: core.AggregationOpUnspecified},
		},
	}
	err := w.Check(agg)
	if err == nil {
		t.Fatal("Unspecified stage was not denied")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("err code = %v, want PERMISSION_DENIED", ce.Code)
	}
}
