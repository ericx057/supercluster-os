package quality

func validity(agg ColumnAgg, th Thresholds) MetricResult {
	var rate float64
	if agg.TotalRows > 0 {
		rate = float64(agg.InvalidCount) / float64(agg.TotalRows)
	}
	sev := SeverityOK
	if th.MaxInvalidRate > 0 && rate > th.MaxInvalidRate {
		sev = SeverityFail
	}
	return MetricResult{
		Family:     FamilyValidity,
		Column:     agg.Column,
		Value:      rate,
		Threshold:  th.MaxInvalidRate,
		Severity:   sev,
		Estimated:  agg.Estimated,
		SampleSize: agg.SampleSize,
		Detail:     map[string]float64{"invalid_count": float64(agg.InvalidCount), "total_rows": float64(agg.TotalRows)},
	}
}
