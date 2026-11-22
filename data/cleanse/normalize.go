package cleanse

import (
	"strings"
	"unicode"
)

type normalizeTransform struct {
	ops []string
}

func (n normalizeTransform) Apply(row Row, column string) (string, Action, error) {
	in := row[column]
	out := in
	for _, op := range n.ops {
		switch op {
		case "trim":
			out = strings.TrimSpace(out)
		case "lowercase":
			out = strings.ToLower(out)
		case "uppercase":
			out = strings.ToUpper(out)
		case "collapse_whitespace":
			out = strings.Join(strings.Fields(out), " ")
		case "strip_control":
			out = strings.Map(func(r rune) rune {
				if unicode.IsControl(r) {
					return -1
				}
				return r
			}, out)
		case "to_valid_utf8":
			out = strings.ToValidUTF8(out, "")
		}
	}
	return out, changedAction(in, out), nil
}
