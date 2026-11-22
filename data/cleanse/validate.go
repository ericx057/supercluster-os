package cleanse

import "regexp"

type validateTransform struct {
	re *regexp.Regexp
}

func (v validateTransform) Apply(row Row, column string) (string, Action, error) {
	in := row[column]
	if v.re.MatchString(in) {
		return in, ActionUnchanged, nil
	}
	return in, ActionQuarantine, nil
}
