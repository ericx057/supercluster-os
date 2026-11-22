package quality

import (
	"context"
	"testing"
)

type fakeSource struct {
	mode           ProfileMode
	aggs           []ColumnAgg
	groups         []TupleGroups
	invs           []InvariantViolation
	aggErr         error
	grpErr         error
	invErr         error
	aggregateCalls int
}

func (f *fakeSource) Mode() ProfileMode { return f.mode }
func (f *fakeSource) Aggregate(_ context.Context, _ string, _ []ColumnSpec) ([]ColumnAgg, error) {
	f.aggregateCalls++
	return f.aggs, f.aggErr
}
func (f *fakeSource) Group(_ context.Context, _ string, _ [][]string, _ int) ([]TupleGroups, error) {
	return f.groups, f.grpErr
}
func (f *fakeSource) Invariants(_ context.Context, _ string, _ []string) ([]InvariantViolation, error) {
	return f.invs, f.invErr
}

var _ Source = (*fakeSource)(nil)

func TestProfileModeString(t *testing.T) {
	cases := map[ProfileMode]string{
		ModePushdown: "pushdown", ModeScan: "scan",
		ModeEstimate: "estimate", ModeUnspecified: "unspecified",
	}
	for m, want := range cases {
		if got := m.String(); got != want {
			t.Errorf("ProfileMode(%d).String() = %q, want %q", int(m), got, want)
		}
	}
}
