package quality

func completeness(agg ColumnAgg, th Thresholds) MetricResult {
	var rate float64
	if agg.TotalRows > 0 {
		rate = float64(agg.NullCount+agg.EmptyCount) / float64(agg.TotalRows)
	}
	sev := SeverityOK
	if th.MaxNullRate > 0 && rate > th.MaxNullRate {
		sev = SeverityFail
	}
	return MetricResult{
		Family:     FamilyCompleteness,
		Column:     agg.Column,
		Value:      rate,
		Threshold:  th.MaxNullRate,
		Severity:   sev,
		Estimated:  agg.Estimated,
		SampleSize: agg.SampleSize,
		Detail: map[string]float64{
			"null_count":  float64(agg.NullCount),
			"empty_count": float64(agg.EmptyCount),
			"total_rows":  float64(agg.TotalRows),
		},
	}
}
