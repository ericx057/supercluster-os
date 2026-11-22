package salesforce

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Allowlist against SOQL injection: letter-led dotted identifiers only.
var soqlIdentifierRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.]*$`)

// SELECT FIELDS(ALL) requires LIMIT <= 200.
const maxSOQLLimit = 200

// Only equality leaves under AND push down; anything else is dropped, so the query under-filters
// (a superset refined downstream) rather than mis-filtering.
func buildSOQL(target string, q core.Query) (string, error) {
	if !soqlIdentifierRE.MatchString(target) {
		return "", core.New(core.INVALID_QUERY, "salesforce_soql_bad_object")
	}
	clauses, err := whereClauses(q.Filter.Root)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString("SELECT FIELDS(ALL) FROM ")
	b.WriteString(target)
	if len(clauses) > 0 {
		b.WriteString(" WHERE ")
		b.WriteString(strings.Join(clauses, " AND "))
	}
	limit := maxSOQLLimit
	if q.Limit > 0 && q.Limit < maxSOQLLimit {
		limit = q.Limit
	}
	b.WriteString(" LIMIT ")
	b.WriteString(strconv.Itoa(limit))
	return b.String(), nil
}

func whereClauses(n core.FilterNode) ([]string, error) {
	if n.Field != "" {
		if n.Op != core.FilterOpEq || len(n.Values) == 0 {
			return nil, nil
		}
		if !soqlIdentifierRE.MatchString(n.Field) {
			return nil, core.New(core.INVALID_QUERY, "salesforce_soql_bad_field")
		}
		lit, ok := soqlLiteral(n.Values[0])
		if !ok {
			return nil, nil
		}
		return []string{n.Field + " = " + lit}, nil
	}
	// OR/NOT change meaning under an AND join, so they are dropped (under-filter).
	if n.Op == core.FilterOpOr || n.Op == core.FilterOpNot {
		return nil, nil
	}
	var out []string
	for _, c := range n.Children {
		childClauses, err := whereClauses(c)
		if err != nil {
			return nil, err
		}
		out = append(out, childClauses...)
	}
	return out, nil
}

func soqlLiteral(v core.FilterValue) (string, bool) {
	plain, ok := core.UnwrapPlaintext(v)
	if !ok || plain == nil {
		return "", false
	}
	switch t := plain.(type) {
	case string:
		return "'" + escapeSOQL(t) + "'", true
	case int64:
		return strconv.FormatInt(t, 10), true
	case float64:
		return strconv.FormatFloat(t, 'g', -1, 64), true
	case bool:
		return strconv.FormatBool(t), true
	}
	return "", false
}

// SOQL escapes with backslashes, not quote doubling; backslash must be escaped first.
func escapeSOQL(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return s
}
