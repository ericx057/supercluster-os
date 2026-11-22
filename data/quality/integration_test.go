package quality

import (
	"context"
	"testing"
)

func dirtyFixture(mode ProfileMode) *fakeSource {
	est := mode == ModeEstimate
	var ss int64
	if est {
		ss = 200
	}
	return &fakeSource{
		mode: mode,
		aggs: []ColumnAgg{
			{Column: "email", TotalRows: 200, NullCount: 40, Distinct: 150, InvalidCount: 20, Estimated: est, SampleSize: ss},
		},
		groups: []TupleGroups{
			{Columns: []string{"email"}, TotalRows: 200, DistinctTuples: 150, DuplicateGroups: 30, DuplicateRows: 50, Estimated: est, SampleSize: ss},
		},
	}
}

func TestProfileAcrossAdapterFamilyPaths(t *testing.T) {
	spec := ProfileSpec{
		Object:    "users",
		Columns:   []ColumnSpec{{Name: "email", Thresholds: Thresholds{MaxNullRate: 0.1, MaxInvalidRate: 0.05, MaxDuplicateRate: 0.1}}},
		KeyTuples: [][]string{{"email"}},
	}
	for _, mode := range []ProfileMode{ModePushdown, ModeScan, ModeEstimate} {
		t.Run(mode.String(), func(t *testing.T) {
			got, err := NewEngine().Profile(context.Background(), dirtyFixture(mode), spec, nil)
			if err != nil {
				t.Fatalf("profile(%s): %v", mode, err)
			}
			byFam := map[MetricFamily]MetricResult{}
			for _, m := range got {
				byFam[m.Family] = m
			}
			if byFam[FamilyCompleteness].Severity != SeverityFail {
				t.Errorf("%s: completeness severity = %v, want fail", mode, byFam[FamilyCompleteness].Severity)
			}
			if byFam[FamilyDuplicates].Severity != SeverityFail {
				t.Errorf("%s: duplicates severity = %v, want fail", mode, byFam[FamilyDuplicates].Severity)
			}
			wantEst := mode == ModeEstimate
			if byFam[FamilyCompleteness].Estimated != wantEst {
				t.Errorf("%s: estimated = %v, want %v", mode, byFam[FamilyCompleteness].Estimated, wantEst)
			}
			if byFam[FamilyDuplicates].Estimated != wantEst {
				t.Errorf("%s: duplicates estimated = %v, want %v", mode, byFam[FamilyDuplicates].Estimated, wantEst)
			}
		})
	}
}
