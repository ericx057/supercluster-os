package audit

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ContentScanner interface {
	Scan(eventJSON []byte) error
}

func NewContentScanner() ContentScanner { return &defaultScanner{} }

type defaultScanner struct{}

func (s *defaultScanner) Scan(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	var root any
	if err := json.Unmarshal(b, &root); err != nil {
		return core.New(core.INTERNAL_ERROR, "scanner: malformed event JSON")
	}
	return s.walk(root, "")
}

func (s *defaultScanner) walk(node any, path string) error {
	switch v := node.(type) {
	case map[string]any:
		for k, child := range v {
			child := child
			next := path + "." + k
			if path == "" {
				next = k
			}
			if err := s.walk(child, next); err != nil {
				return err
			}
		}
	case []any:
		for i, child := range v {
			if err := s.walk(child, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	case string:
		return checkString(v, path)
	}
	return nil
}

type scanRule struct {
	name string
	test func(s string) bool
}

var stringRules = []scanRule{
	{name: "credit-card", test: isCreditCardLike},
	{name: "email", test: isEmailLike},
	{name: "uuid", test: isUUIDLike},
	{name: "phone", test: isPhoneLike},
	{name: "bare-hex", test: isBareHexLike},
}

var uuidRe = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)

var emailRe = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)

var bareHexRe = regexp.MustCompile(`(?i)\b[0-9a-f]{64}\b`)

func isUUIDLike(s string) bool { return uuidRe.MatchString(s) }

func isEmailLike(s string) bool { return emailRe.MatchString(s) }

const (
	minCardDigits  = 13
	maxCardDigits  = 19
	minPhoneDigits = 10

	hashedValuePrefix = "sha256:"
)

func isCreditCardLike(s string) bool {
	var digitRun []byte
	runContainsCard := func() bool {
		if len(digitRun) < minCardDigits {
			return false
		}
		for windowLen := minCardDigits; windowLen <= maxCardDigits && windowLen <= len(digitRun); windowLen++ {
			for i := 0; i+windowLen <= len(digitRun); i++ {
				window := string(digitRun[i : i+windowLen])
				if hasDistinctDigits(window) && luhn(window) {
					return true
				}
			}
		}
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
			digitRun = append(digitRun, c)
		case c == '-' || c == ' ':
		default:
			if runContainsCard() {
				return true
			}
			digitRun = digitRun[:0]
		}
	}
	return runContainsCard()
}

func isPhoneLike(s string) bool {
	stripped := stripPhoneSeparators(s)
	if len(stripped) < minPhoneDigits {
		return false
	}
	for _, r := range stripped {
		if r < '0' || r > '9' {
			return false
		}
	}
	return hasDistinctDigits(stripped)
}

func hasDistinctDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	first := s[0]
	for i := 1; i < len(s); i++ {
		if s[i] != first {
			return true
		}
	}
	return false
}

func stripPhoneSeparators(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch r {
		case '-', '+', '.', ' ', '(', ')':
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func isBareHexLike(s string) bool { return bareHexRe.MatchString(s) }

func luhn(s string) bool {
	if len(s) < minCardDigits {
		return false
	}
	sum := 0
	alt := false
	for i := len(s) - 1; i >= 0; i-- {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
		d := int(c - '0')
		if alt {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		alt = !alt
	}
	return sum%10 == 0
}

func isValidHashedValue(s string) bool {
	if !strings.HasPrefix(s, hashedValuePrefix) {
		return false
	}
	hexPart := s[len(hashedValuePrefix):]
	if len(hexPart) != 64 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func checkString(s, path string) error {
	if isValidHashedValue(s) {
		return nil
	}
	for _, rule := range stringRules {
		if rule.test(s) {
			return scannerReject(path, rule.name)
		}
	}
	return nil
}

func scannerReject(path, rule string) *core.Error {
	return core.Wrap(
		core.INTERNAL_ERROR,
		nil,
		core.Field{Key: "field", Value: path},
		core.Field{Key: "rule", Value: rule},
	)
}
