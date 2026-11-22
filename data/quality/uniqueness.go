package quality

import "strings"

const defaultMaxKeyArity = 3

func uniqueness(agg ColumnAgg, th Thresholds) MetricResult {
	var ratio float64
	if agg.TotalRows > 0 {
		ratio = float64(agg.Distinct) / float64(agg.TotalRows)
	}
	sev := SeverityOK
	if th.MinDistinctRatio > 0 && ratio < th.MinDistinctRatio {
		sev = SeverityFail
	}
	return MetricResult{
		Family:     FamilyUniqueness,
		Column:     agg.Column,
		Value:      ratio,
		Threshold:  th.MinDistinctRatio,
		Severity:   sev,
		Estimated:  agg.Estimated,
		SampleSize: agg.SampleSize,
		Detail:     map[string]float64{"distinct_count": float64(agg.Distinct), "total_rows": float64(agg.TotalRows)},
	}
}

func candidateKeys(groups []TupleGroups, maxArity int) []MetricResult {
	if maxArity <= 0 {
		maxArity = defaultMaxKeyArity
	}
	var out []MetricResult
	for _, g := range groups {
		if len(g.Columns) > maxArity || g.TotalRows == 0 {
			continue
		}
		if g.DistinctTuples == g.TotalRows {
			out = append(out, MetricResult{
				Family:     FamilyUniqueness,
				Column:     strings.Join(g.Columns, ","),
				Value:      1.0,
				Severity:   SeverityOK,
				Estimated:  g.Estimated,
				SampleSize: g.SampleSize,
				Detail:     map[string]float64{"arity": float64(len(g.Columns))},
			})
		}
	}
	return out
}
