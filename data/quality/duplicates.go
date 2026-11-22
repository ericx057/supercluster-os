package quality

import "strings"

func duplicates(g TupleGroups, th Thresholds) MetricResult {
	var rate float64
	if g.TotalRows > 0 {
		rate = float64(g.DuplicateRows) / float64(g.TotalRows)
	}
	sev := SeverityOK
	if th.MaxDuplicateRate > 0 && rate > th.MaxDuplicateRate {
		sev = SeverityFail
	}
	return MetricResult{
		Family:     FamilyDuplicates,
		Column:     strings.Join(g.Columns, ","),
		Value:      rate,
		Threshold:  th.MaxDuplicateRate,
		Severity:   sev,
		Estimated:  g.Estimated,
		SampleSize: g.SampleSize,
		Detail: map[string]float64{
			"duplicate_groups": float64(g.DuplicateGroups),
			"duplicate_rows":   float64(g.DuplicateRows),
			"total_rows":       float64(g.TotalRows),
		},
	}
}
