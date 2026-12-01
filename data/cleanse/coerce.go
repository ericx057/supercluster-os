package cleanse

import (
	"math"
	"strconv"
	"strings"
	"time"
)

func strftimeToGoLayout(f string) string {
	return strings.NewReplacer(
		"YYYY", "2006",
		"MM", "01",
		"DD", "02",
		"HH", "15",
		"mm", "04",
		"ss", "05",
	).Replace(f)
}

type coerceTransform struct {
	to         string
	fromLayout string
}

func (c coerceTransform) Apply(row Row, column string) (string, Action, error) {
	in := row[column]
	if in == "" {
		return in, ActionUnchanged, nil
	}
	trimmed := strings.TrimSpace(in)
	switch c.to {
	case "int":
		v, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return in, ActionQuarantine, nil
		}
		out := strconv.FormatInt(v, 10)
		return out, changedAction(in, out), nil
	case "float", "number":
		v, err := strconv.ParseFloat(trimmed, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return in, ActionQuarantine, nil
		}
		out := strconv.FormatFloat(v, 'g', -1, 64)
		return out, changedAction(in, out), nil
	case "bool":
		v, err := strconv.ParseBool(trimmed)
		if err != nil {
			return in, ActionQuarantine, nil
		}
		out := strconv.FormatBool(v)
		return out, changedAction(in, out), nil
	case "date", "datetime":
		ts, err := time.Parse(c.fromLayout, trimmed)
		if err != nil {
			return in, ActionQuarantine, nil
		}
		layout := time.DateOnly
		if c.to == "datetime" {
			layout = time.RFC3339
		}
		out := ts.Format(layout)
		return out, changedAction(in, out), nil
	default:
		return in, ActionUnchanged, nil
	}
}
