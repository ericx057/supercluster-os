package result

import (
	"regexp"
	"strconv"
	"strings"
)

const regionGlobal = "global"

type patternDef struct {
	name         string
	regions      []string
	expr         string
	validator    func(string) bool
	retryTrimmed bool
}

// Every regex stays within RE2. Patterns are always registered so tenant lists can name
// them outside their regions.
var defaultDefs = []patternDef{
	{
		// Dashed and bare nine-digit forms; nine-digit false positives are accepted.
		name:    "us_ssn",
		regions: []string{"us"},
		expr:    `\b\d{3}-\d{2}-\d{4}\b|\b\d{9}\b`,
	},
	{
		name:         "credit_card",
		regions:      []string{"us", "eu", "ca", regionGlobal},
		expr:         `\b(?:\d[ -]?){12,18}\d\b`,
		validator:    luhnValid,
		retryTrimmed: true,
	},
	{
		name:    "phone_e164",
		regions: []string{"us", "eu", "ca", regionGlobal},
		expr:    `\+[1-9]\d{7,14}`,
	},
	{
		name:    "email",
		regions: []string{"us", "eu", "ca", regionGlobal},
		expr:    `[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`,
	},
	{
		name:      "ipv4",
		regions:   []string{"us", "eu", "ca", regionGlobal},
		expr:      `\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`,
		validator: ipv4Valid,
	},
	{
		name:    "ipv6",
		regions: []string{"us", "eu", "ca", regionGlobal},
		expr:    `(?:[A-Fa-f0-9]{1,4}:){2,7}(?::[A-Fa-f0-9]{1,4}|[A-Fa-f0-9]{1,4})|::[A-Fa-f0-9]{1,4}(?::[A-Fa-f0-9]{1,4}){0,6}`,
	},
	{
		name:    "aws_access_key",
		regions: []string{"us", "eu", "ca", regionGlobal},
		expr:    `\b(?:AKIA|ASIA)[A-Z0-9]{16}\b`,
	},
	{
		name:    "jwt",
		regions: []string{"us", "eu", "ca", regionGlobal},
		expr:    `\beyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\b`,
	},
	{
		// The grouped branch is greedy, so a trailing token can enlarge the span past the checksum;
		// RetryTrimmed recovers it. {2,7} is the ISO 13616 group range.
		name:         "iban",
		regions:      []string{"us", "eu", "ca", regionGlobal},
		expr:         `\b[A-Z]{2}[0-9]{2}(?:[A-Z0-9]{11,30}|(?: [A-Z0-9]{4}){2,7}(?: [A-Z0-9]{1,3})?)\b`,
		validator:    ibanValid,
		retryTrimmed: true,
	},
	{
		// The second branch takes the whole hyphen/dot-joined token (RE2 has no lookbehind), so
		// the validator rejects part numbers like ABC-987-654-3210 instead of redacting their tail.
		name:      "phone_us_national",
		regions:   []string{"us", "ca"},
		expr:      `(?:\(\d{3}\) ?\d{3}-\d{4}\b|\b[0-9A-Za-z]+(?:[-.][0-9A-Za-z]+)+\b)`,
		validator: phoneUSNationalValid,
	},
	{
		// The dot is required so bare SKU-like codes (A12) never match. In no region default;
		// tenants opt in via PolicyMeta.ScrubberPatterns.
		name:    "icd10",
		regions: nil,
		expr:    `\b[A-TV-Z]\d{2}\.[A-Z0-9]{1,4}\b`,
	},
}

// No date-of-birth detector, deliberately.

var compiledDefaults = compileDefaults()

func compileDefaults() []Pattern {
	out := make([]Pattern, len(defaultDefs))
	for i, d := range defaultDefs {
		out[i] = Pattern{
			Name:         d.name,
			Regions:      append([]string(nil), d.regions...),
			Regex:        regexp.MustCompile(d.expr),
			Validator:    d.validator,
			RetryTrimmed: d.retryTrimmed,
		}
	}
	return out
}

func DefaultPatterns() []Pattern {
	out := make([]Pattern, len(compiledDefaults))
	for i, p := range compiledDefaults {
		p.Regions = append([]string(nil), p.Regions...)
		out[i] = p
	}
	return out
}

// Unrecognised regions fail closed to fallbackPatternNames rather than the global set,
// which omits us_ssn.
func DefaultPatternNames(region string) []string {
	canon := canonicalRegion(region)
	if canon == "" {
		canon = regionGlobal
	}
	if !knownRegion(canon) {
		return fallbackPatternNames()
	}
	out := make([]string, 0, len(defaultDefs))
	for _, d := range defaultDefs {
		for _, r := range d.regions {
			if r == canon {
				out = append(out, d.name)
				break
			}
		}
	}
	return out
}

// Collapses AWS-style regions (us-east-1) to their geography token (us).
func canonicalRegion(region string) string {
	r := strings.ToLower(strings.TrimSpace(region))
	if i := strings.IndexByte(r, '-'); i > 0 {
		r = r[:i]
	}
	return r
}

// Patterns in no region's defaults (icd10) stay out: enabling them would over-redact every column.
func fallbackPatternNames() []string {
	out := make([]string, 0, len(defaultDefs))
	for _, d := range defaultDefs {
		if len(d.regions) == 0 {
			continue
		}
		out = append(out, d.name)
	}
	return out
}

func knownRegion(region string) bool {
	switch region {
	case "us", "eu", "ca", regionGlobal:
		return true
	default:
		return false
	}
}

const (
	cardMinDigits = 12
	cardMaxDigits = 19

	ibanMinLen = 15
	ibanMaxLen = 34
	// Country code plus check digits, moved to the end before the MOD 97 check.
	ibanHeaderLen = 4
	ibanModulus   = 97

	usNationalDigits  = 10
	exchangeCodeIndex = 3
)

func luhnValid(s string) bool {
	digits := make([]int, 0, len(s))
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			digits = append(digits, int(r-'0'))
		case r == ' ' || r == '-':
		default:
			return false
		}
	}
	if len(digits) < cardMinDigits || len(digits) > cardMaxDigits {
		return false
	}
	var sum int
	parity := len(digits) % 2
	for i, d := range digits {
		if i%2 == parity {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
	}
	return sum%10 == 0
}

func ipv4Valid(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) != 4 {
		return false
	}
	for _, p := range parts {
		if p == "" || len(p) > 3 {
			return false
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 || n > 255 {
			return false
		}
	}
	return true
}

// ISO 7064 MOD 97-10, folded a digit at a time so no integer exceeds the modulus.
func ibanValid(s string) bool {
	clean := make([]byte, 0, len(s))
	for _, r := range s {
		switch {
		case r == ' ':
		case r >= 'A' && r <= 'Z':
			clean = append(clean, byte(r))
		case r >= '0' && r <= '9':
			clean = append(clean, byte(r))
		default:
			return false
		}
	}
	if len(clean) < ibanMinLen || len(clean) > ibanMaxLen {
		return false
	}
	rearranged := append(append([]byte{}, clean[ibanHeaderLen:]...), clean[:ibanHeaderLen]...)
	remainder := 0
	for _, c := range rearranged {
		switch {
		case c >= '0' && c <= '9':
			remainder = (remainder*10 + int(c-'0')) % ibanModulus
		case c >= 'A' && c <= 'Z':
			v := int(c-'A') + 10
			remainder = (remainder*10 + v/10) % ibanModulus
			remainder = (remainder*10 + v%10) % ibanModulus
		}
	}
	return remainder == 1
}

// Area and exchange codes must start with 2-9; a leading country code 1 is stripped first.
func phoneUSNationalValid(s string) bool {
	digits := make([]byte, 0, usNationalDigits+1)
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			digits = append(digits, byte(r))
		case r == '-' || r == '.' || r == '(' || r == ')' || r == ' ':
		default:
			return false
		}
	}
	if len(digits) == usNationalDigits+1 && digits[0] == '1' {
		digits = digits[1:]
	}
	if len(digits) != usNationalDigits {
		return false
	}
	if digits[0] == '0' || digits[0] == '1' {
		return false
	}
	if digits[exchangeCodeIndex] == '0' || digits[exchangeCodeIndex] == '1' {
		return false
	}
	return true
}
