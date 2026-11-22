package gateway

import (
	"math"
	"strconv"
)

// Column kinds a FederatedResult reports in Kinds; any other key stays a JSON string.
const (
	KindInt   = "int"
	KindFloat = "float"
	KindBool  = "bool"

	// jsonSafeInt is the largest magnitude a JSON number carries exactly in an IEEE double.
	jsonSafeInt = 1 << 53
)

// Integers beyond 2^53 and unparsable cells stay strings.
func typedRows(recs []FederatedRecord, kinds map[string]string) []map[string]any {
	rows := make([]map[string]any, len(recs))
	for i, r := range recs {
		row := make(map[string]any, len(r.Fields))
		for k, v := range r.Fields {
			row[k] = typedCell(v, kinds[k])
		}
		rows[i] = row
	}
	return rows
}

func typedCell(v, kind string) any {
	switch kind {
	case KindInt:
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > -jsonSafeInt && n < jsonSafeInt {
			return n
		}
	case KindFloat:
		if f, err := strconv.ParseFloat(v, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f
		}
	case KindBool:
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return v
}
