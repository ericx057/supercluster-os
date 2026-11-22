package core

import (
	"regexp"
	"strings"
)

const SuggestionSourceBuiltin = "builtin"

// tableQualifiedConfidence discounts a match that needed the table name: the evidence is one step removed.
const tableQualifiedConfidence = 0.7

type nameRule struct {
	re         *regexp.Regexp
	tier       Sensitivity
	category   string
	confidence float64
}

func normalise(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 8)
	runes := []rune(s)
	for i, r := range runes {
		switch {
		case r == '_' || r == '-' || r == ' ' || r == '.':
			b.WriteByte(' ')
		case r >= 'A' && r <= 'Z':
			// Insert a boundary at a lower-to-upper transition so
			// emailAddress splits, but EMAIL does not shatter.
			if i > 0 && runes[i-1] >= 'a' && runes[i-1] <= 'z' {
				b.WriteByte(' ')
			}
			b.WriteRune(r - 'A' + 'a')
		default:
			b.WriteRune(r)
		}
	}
	return " " + strings.Join(strings.Fields(b.String()), " ") + " "
}

// word matches whole words: substrings would classify latency_ms as a location.
func word(alts string) *regexp.Regexp {
	return regexp.MustCompile(`(?:^| )(?:` + alts + `)(?: |$)`)
}

// Ordered most specific first; the first match wins.
var nameRules = []nameRule{
	{word(`ssn|social security number|social security|tax id|sin`), SensitivityRestricted, "SSN", 0.95},
	{word(`card number|credit card|cc number|pan|card no`), SensitivityRestricted, "CARD", 0.95},
	{word(`passport|passport number|national id|drivers license|driver license`), SensitivityRestricted, "GOVT_ID", 0.9},
	{word(`password|passwd|secret|api key|access key|private key|token`), SensitivityRestricted, "CREDENTIAL", 0.95},
	{word(`mrn|diagnosis|icd|medical record|health record`), SensitivityRestricted, "HEALTH", 0.9},
	{word(`email|email address|e mail`), SensitivityConfidential, "EMAIL", 0.95},
	{word(`phone|phone number|mobile|telephone|msisdn`), SensitivityConfidential, "PHONE", 0.85},
	{word(`dob|date of birth|birth date|birthdate|birthday`), SensitivityConfidential, "DOB", 0.9},
	{word(`salary|compensation|wage|income|pay rate`), SensitivityConfidential, "COMPENSATION", 0.85},
	{word(`address|street|street address|postcode|postal code|zip|zipcode`), SensitivityConfidential, "ADDRESS", 0.8},
	{word(`ip|ip address|latitude|longitude|geo|lat|lon|lng`), SensitivityConfidential, "LOCATION", 0.75},
	{word(`first name|last name|full name|surname|given name|legal name`), SensitivityConfidential, "NAME", 0.8},
	{word(`gender|race|ethnicity|religion|orientation|disability`), SensitivityRestricted, "PROTECTED", 0.9},
}

var freeTextTypes = map[string]bool{
	"text": true, "clob": true, "json": true, "jsonb": true, "xml": true, "bytea": true,
}

// ClassifyColumn proposes a tier from a column's name and type only; it never reads a row.
// Category "" means no rule matched; "UNREADABLE" with zero confidence means opaque free text.
func ClassifyColumn(table, column, sqlType string) (Sensitivity, string, float64) {
	normalised := normalise(column)
	for _, r := range nameRules {
		if r.re.MatchString(normalised) {
			return r.tier, r.category, r.confidence
		}
	}
	// A table-qualified second pass catches patient_records.number. It over-reaches upward,
	// the safe direction for a proposal an operator must accept.
	qualified := normalise(table + " " + column)
	for _, r := range nameRules {
		if r.re.MatchString(qualified) {
			return r.tier, r.category, r.confidence * tableQualifiedConfidence
		}
	}
	if freeTextTypes[strings.ToLower(strings.TrimSpace(sqlType))] {
		return SensitivityInternal, "UNREADABLE", 0
	}
	return SensitivityInternal, "", 0
}

// ClassifyObject returns the maximum of its columns; an object with no columns is INTERNAL, not PUBLIC.
func ClassifyObject(cols []Sensitivity) Sensitivity {
	out := SensitivityInternal
	for _, c := range cols {
		if c > out {
			out = c
		}
	}
	return out
}
