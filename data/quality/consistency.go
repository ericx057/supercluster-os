package quality

func consistency(iv InvariantViolation) MetricResult {
	var rate float64
	if iv.TotalRows > 0 {
		rate = float64(iv.Violations) / float64(iv.TotalRows)
	}
	sev := SeverityOK
	if iv.Violations > 0 {
		sev = SeverityFail
	}
	return MetricResult{
		Family:     FamilyConsistency,
		Value:      rate,
		Severity:   sev,
		Label:      iv.Invariant,
		Estimated:  iv.Estimated,
		SampleSize: iv.SampleSize,
		Detail:     map[string]float64{"violations": float64(iv.Violations), "total_rows": float64(iv.TotalRows)},
	}
}
