package quality

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

func distribution(agg ColumnAgg, redaction core.RedactionRule) MetricResult {
	var rate float64
	if agg.TotalRows > 0 {
		rate = float64(agg.OutlierCount) / float64(agg.TotalRows)
	}
	detail := map[string]float64{
		"outlier_count": float64(agg.OutlierCount),
		"total_rows":    float64(agg.TotalRows),
	}
	if agg.HasNumeric {
		if redaction == core.RedactionNone {
			detail["min"] = agg.Min
			detail["max"] = agg.Max
			detail["p25"] = agg.Quantiles[0]
			detail["p50"] = agg.Quantiles[1]
			detail["p75"] = agg.Quantiles[2]
		} else {
			detail["summarised"] = 1
		}
	}
	return MetricResult{
		Family:     FamilyDistribution,
		Column:     agg.Column,
		Value:      rate,
		Severity:   SeverityOK,
		Estimated:  agg.Estimated,
		SampleSize: agg.SampleSize,
		Detail:     detail,
	}
}
