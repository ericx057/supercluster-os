package result

import (
	"context"
	"strings"
	"testing"
)

func TestDefaultPatterns_AreAllPresent(t *testing.T) {
	t.Parallel()
	want := []string{
		"us_ssn", "credit_card", "phone_e164", "email",
		"ipv4", "ipv6", "aws_access_key", "jwt",
		"iban", "phone_us_national", "icd10",
	}
	got := patternNames(DefaultPatterns())
	for _, n := range want {
		if !contains(got, n) {
			t.Fatalf("DefaultPatterns missing %q; got %v", n, got)
		}
	}
}

func TestDefaultPatterns_USSet_MatchesCompanionDoc(t *testing.T) {
	t.Parallel()
	want := []string{
		"us_ssn", "credit_card", "phone_e164", "email", "ipv4", "ipv6",
		"aws_access_key", "jwt", "iban", "phone_us_national",
	}
	got := DefaultPatternNames("us")
	if !equalStringSet(got, want) {
		t.Fatalf("DefaultPatternNames(us) = %v; want %v", got, want)
	}
}

func TestDefaultPatterns_EUSet_MatchesCompanionDoc(t *testing.T) {
	t.Parallel()
	want := []string{"credit_card", "phone_e164", "email", "ipv4", "ipv6", "aws_access_key", "jwt", "iban"}
	got := DefaultPatternNames("eu")
	if !equalStringSet(got, want) {
		t.Fatalf("DefaultPatternNames(eu) = %v; want %v", got, want)
	}
}

func TestDefaultPatterns_USSet_GainsNewDetectors_NotICD10(t *testing.T) {
	t.Parallel()
	got := DefaultPatternNames("us")
	for _, n := range []string{"iban", "phone_us_national"} {
		if !contains(got, n) {
			t.Fatalf("DefaultPatternNames(us) = %v; want to include %q", got, n)
		}
	}
	if contains(got, "icd10") {
		t.Fatalf("DefaultPatternNames(us) = %v; must NOT include icd10", got)
	}
}

func TestDefaultPatterns_NoRegionLostAPattern(t *testing.T) {
	t.Parallel()
	baselines := map[string][]string{
		"us":     {"us_ssn", "credit_card", "phone_e164", "email", "ipv4", "ipv6", "aws_access_key", "jwt"},
		"eu":     {"credit_card", "phone_e164", "email", "ipv4", "ipv6", "aws_access_key", "jwt"},
		"ca":     {"credit_card", "phone_e164", "email", "ipv4", "ipv6", "aws_access_key", "jwt"},
		"global": {"credit_card", "phone_e164", "email", "ipv4", "ipv6", "aws_access_key", "jwt"},
	}
	for region, baseline := range baselines {
		got := DefaultPatternNames(region)
		for _, n := range baseline {
			if !contains(got, n) {
				t.Fatalf("DefaultPatternNames(%s) = %v; lost pre-existing pattern %q", region, got, n)
			}
		}
	}
}

type patternCase struct {
	name           string
	patternNames   []string
	input          string
	matchExpected  bool
	mustNotContain string
	mustContain    string
}

func TestDefaultPatterns_PositiveAndNegativeCases(t *testing.T) {
	t.Parallel()
	cases := []patternCase{
		{
			name:           "us_ssn/positive",
			patternNames:   []string{"us_ssn"},
			input:          "SSN: 123-45-6789 trailing",
			matchExpected:  true,
			mustNotContain: "123-45-6789",
		},
		{
			name:          "us_ssn/negative_wrong_shape",
			patternNames:  []string{"us_ssn"},
			input:         "ID: 123-456-789 trailing",
			matchExpected: false,
		},
		{
			name:           "credit_card/positive_luhn_valid",
			patternNames:   []string{"credit_card"},
			input:          "card 4111 1111 1111 1111 thanks",
			matchExpected:  true,
			mustNotContain: "4111 1111 1111 1111",
		},
		{
			name:          "credit_card/negative_luhn_invalid",
			patternNames:  []string{"credit_card"},
			input:         "card 4111 1111 1111 1112 thanks",
			matchExpected: false,
		},
		{
			name:           "phone_e164/positive",
			patternNames:   []string{"phone_e164"},
			input:          "call +14155552671 today",
			matchExpected:  true,
			mustNotContain: "+14155552671",
		},
		{
			name:          "phone_e164/negative_no_plus",
			patternNames:  []string{"phone_e164"},
			input:         "call 14155552671 today",
			matchExpected: false,
		},
		{
			name:           "email/positive",
			patternNames:   []string{"email"},
			input:          "ping alice@example.com please",
			matchExpected:  true,
			mustNotContain: "alice@example.com",
		},
		{
			name:          "email/negative_no_at",
			patternNames:  []string{"email"},
			input:         "ping alice.example.com please",
			matchExpected: false,
		},
		{
			name:           "ipv4/positive",
			patternNames:   []string{"ipv4"},
			input:          "ip=192.0.2.1 ok",
			matchExpected:  true,
			mustNotContain: "192.0.2.1",
		},
		{
			name:          "ipv4/negative_invalid_octet",
			patternNames:  []string{"ipv4"},
			input:         "ip=999.0.0.1 ok",
			matchExpected: false,
		},
		{
			name:           "ipv6/positive_compact",
			patternNames:   []string{"ipv6"},
			input:          "ip=2001:db8::1 ok",
			matchExpected:  true,
			mustNotContain: "2001:db8::1",
		},
		{
			name:           "aws_access_key/positive_AKIA",
			patternNames:   []string{"aws_access_key"},
			input:          "key AKIA1234567890ABCDEF env",
			matchExpected:  true,
			mustNotContain: "AKIA1234567890ABCDEF",
		},
		{
			name:           "aws_access_key/positive_ASIA",
			patternNames:   []string{"aws_access_key"},
			input:          "key ASIA1234567890ABCDEF env",
			matchExpected:  true,
			mustNotContain: "ASIA1234567890ABCDEF",
		},
		{
			name:          "aws_access_key/negative_wrong_prefix",
			patternNames:  []string{"aws_access_key"},
			input:         "key AKIB1234567890ABCDEF env",
			matchExpected: false,
		},
		{
			name:           "jwt/positive",
			patternNames:   []string{"jwt"},
			input:          "tok eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.SflKxwR_JfH env",
			matchExpected:  true,
			mustNotContain: "eyJhbGciOiJIUzI1NiJ9",
		},
		{
			name:          "jwt/negative_bare_base64",
			patternNames:  []string{"jwt"},
			input:         "tok aGVsbG8gd29ybGQ env",
			matchExpected: false,
		},
		{
			name:           "iban/positive",
			patternNames:   []string{"iban"},
			input:          "acct GB29NWBK60161331926819 wire",
			matchExpected:  true,
			mustNotContain: "GB29NWBK60161331926819",
		},
		{
			name:          "iban/negative_bad_checksum",
			patternNames:  []string{"iban"},
			input:         "acct GB29NWBK60161331926818 wire",
			matchExpected: false,
		},
		{
			name:           "iban/positive_trailing_currency_code",
			patternNames:   []string{"iban"},
			input:          "Refund issued to IBAN GB29NWBK60161331926819 GBP",
			matchExpected:  true,
			mustNotContain: "GB29NWBK60161331926819",
		},
		{
			name:           "iban/positive_trailing_word",
			patternNames:   []string{"iban"},
			input:          "Please wire GB29NWBK60161331926819 ASAP",
			matchExpected:  true,
			mustNotContain: "GB29NWBK60161331926819",
		},
		{
			name:           "iban/positive_grouped",
			patternNames:   []string{"iban"},
			input:          "acct GB29 NWBK 6016 1331 9268 19 wire",
			matchExpected:  true,
			mustNotContain: "GB29 NWBK 6016 1331 9268 19",
		},
		{
			name:           "iban/positive_grouped_short_final_group",
			patternNames:   []string{"iban"},
			input:          "acct NO93 8601 1117 947 wire",
			matchExpected:  true,
			mustNotContain: "NO93 8601 1117 947",
		},
		{
			name:           "iban/positive_grouped_trailing_currency_code",
			patternNames:   []string{"iban"},
			input:          "Refund to BE68 5390 0754 7034 EURO",
			matchExpected:  true,
			mustNotContain: "BE68 5390 0754 7034",
			mustContain:    "EURO",
		},
		{
			name:           "iban/positive_grouped_trailing_year",
			patternNames:   []string{"iban"},
			input:          "Wire ES91 2100 0418 4502 0005 1332 2024 batch",
			matchExpected:  true,
			mustNotContain: "ES91 2100 0418 4502 0005 1332",
			mustContain:    "2024 batch",
		},
		{
			name:           "iban/positive_grouped_two_trailing_tokens",
			patternNames:   []string{"iban"},
			input:          "acct BE68 5390 0754 7034 EURO 2024 tail",
			matchExpected:  true,
			mustNotContain: "BE68 5390 0754 7034",
			mustContain:    "EURO 2024 tail",
		},
		{
			name:          "iban/negative_grouped_bad_checksum",
			patternNames:  []string{"iban"},
			input:         "acct GB29 NWBK 6016 1331 9268 18 wire",
			matchExpected: false,
		},
		{
			name:          "iban/negative_grouped_random_tokens",
			patternNames:  []string{"iban"},
			input:         "batch AB12 CDEF GHIJ KLMN done",
			matchExpected: false,
		},
		{
			name:           "phone_us_national/positive",
			patternNames:   []string{"phone_us_national"},
			input:          "call 415-555-0182 today",
			matchExpected:  true,
			mustNotContain: "415-555-0182",
		},
		{
			name:           "phone_us_national/positive_parenthesised_embedded_in_sentence",
			patternNames:   []string{"phone_us_national"},
			input:          "Callback (415) 555-0182 tomorrow.",
			matchExpected:  true,
			mustNotContain: "(415) 555-0182",
		},
		{
			name:           "phone_us_national/positive_dotted",
			patternNames:   []string{"phone_us_national"},
			input:          "call 415.555.0182 today",
			matchExpected:  true,
			mustNotContain: "415.555.0182",
		},
		{
			name:          "phone_us_national/negative_area_starts_1",
			patternNames:  []string{"phone_us_national"},
			input:         "call 111-555-0182 today",
			matchExpected: false,
		},
		{
			name:          "phone_us_national/negative_area_starts_0",
			patternNames:  []string{"phone_us_national"},
			input:         "call 011-555-0182 today",
			matchExpected: false,
		},
		{
			name:           "phone_us_national/positive_parenthesised_no_space",
			patternNames:   []string{"phone_us_national"},
			input:          "call (415)555-0182 today",
			matchExpected:  true,
			mustNotContain: "(415)555-0182",
		},
		{
			name:           "phone_us_national/positive_leading_country_code",
			patternNames:   []string{"phone_us_national"},
			input:          "call 1-800-555-0182 today",
			matchExpected:  true,
			mustNotContain: "800-555-0182",
		},
		{
			name:          "phone_us_national/negative_inside_sku",
			patternNames:  []string{"phone_us_national"},
			input:         "sku ABC-987-654-3210",
			matchExpected: false,
		},
		{
			name:          "phone_us_national/negative_inside_part_number",
			patternNames:  []string{"phone_us_national"},
			input:         "part PN-234-567-8901 qty 3",
			matchExpected: false,
		},
		{
			name:          "phone_us_national/negative_inside_version_string",
			patternNames:  []string{"phone_us_national"},
			input:         "build 3.204.567.8912 released",
			matchExpected: false,
		},
		{
			name:          "phone_us_national/negative_inside_lot_number",
			patternNames:  []string{"phone_us_national"},
			input:         "lot 12-345-678-9012 recv",
			matchExpected: false,
		},
		{
			name:           "icd10/positive_when_enabled",
			patternNames:   []string{"icd10"},
			input:          "dx J45.909 noted",
			matchExpected:  true,
			mustNotContain: "J45.909",
		},
		{
			name:          "icd10/negative_bare_letter_two_digits",
			patternNames:  []string{"icd10"},
			input:         "order A12 shipped",
			matchExpected: false,
		},
	}

	s := NewScrubber(DefaultPatterns(), scrubberTestDeadline)
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			out, stats, err := s.Apply(context.Background(), []Row{makeStringRow("n", tc.input)}, PolicyMeta{
				Region:           "global",
				ScrubberPatterns: tc.patternNames,
			})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			gotStr := out[0].Columns[0].Value.StringVal
			if tc.matchExpected {
				if stats.RowsScrubbed != 1 {
					t.Fatalf("RowsScrubbed = %d, want 1", stats.RowsScrubbed)
				}
				if tc.mustNotContain != "" && strings.Contains(gotStr, tc.mustNotContain) {
					t.Fatalf("output %q still contains %q", gotStr, tc.mustNotContain)
				}
				if tc.mustContain != "" && !strings.Contains(gotStr, tc.mustContain) {
					t.Fatalf("output %q lost %q to over-redaction", gotStr, tc.mustContain)
				}
			} else {
				if stats.RowsScrubbed != 0 {
					t.Fatalf("RowsScrubbed = %d on negative case, want 0; output=%q", stats.RowsScrubbed, gotStr)
				}
				if gotStr != tc.input {
					t.Fatalf("negative case mutated input: got %q want %q", gotStr, tc.input)
				}
			}
		})
	}
}

func TestDefaultPatterns_USSSN_OnlyTaggedRegions(t *testing.T) {
	t.Parallel()
	for _, p := range DefaultPatterns() {
		if p.Name != "us_ssn" {
			continue
		}
		if !contains(p.Regions, "us") {
			t.Fatalf("us_ssn regions = %v; want to include us", p.Regions)
		}
		if contains(p.Regions, "eu") {
			t.Fatalf("us_ssn regions = %v; must not include eu", p.Regions)
		}
		return
	}
	t.Fatal("us_ssn not present in DefaultPatterns")
}

func patternNames(ps []Pattern) []string {
	out := make([]string, 0, len(ps))
	for _, p := range ps {
		out = append(out, p.Name)
	}
	return out
}
