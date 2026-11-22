package result

import (
	"context"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const scrubberTestDeadline = 5 * time.Second

func newDefaultScrubber(t *testing.T) *Scrubber {
	t.Helper()
	return NewScrubber(DefaultPatterns(), scrubberTestDeadline)
}

func TestScrubber_Name_IsCanonical(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	if got := s.Name(); got != StageNameScrubber {
		t.Fatalf("Name() = %q, want %q", got, StageNameScrubber)
	}
}

func TestScrubber_DefaultRegion_USPicksSSN(t *testing.T) {
	t.Parallel()
	usNames := DefaultPatternNames("us")
	if !contains(usNames, "us_ssn") {
		t.Fatalf("DefaultPatternNames(\"us\") = %v; want to include us_ssn", usNames)
	}
	euNames := DefaultPatternNames("eu")
	if contains(euNames, "us_ssn") {
		t.Fatalf("DefaultPatternNames(\"eu\") = %v; must not include us_ssn", euNames)
	}
}

func TestScrubber_DefaultRegion_UnknownFailsClosedToAllPatterns(t *testing.T) {
	t.Parallel()
	got := DefaultPatternNames("does-not-exist")
	if !equalStringSet(got, fallbackPatternNames()) {
		t.Fatalf("unknown region = %v; want fallback set %v", got, fallbackPatternNames())
	}
	if !contains(got, "us_ssn") {
		t.Fatalf("unknown region = %v; must include us_ssn (fail closed)", got)
	}
}

func TestScrubber_DefaultRegion_UnknownDoesNotEnableRegionlessPattern(t *testing.T) {
	t.Parallel()
	for _, region := range []string{"emea", "apac", "usa", "does-not-exist"} {
		got := DefaultPatternNames(region)
		if contains(got, "icd10") {
			t.Fatalf("DefaultPatternNames(%q) = %v; must NOT include icd10", region, got)
		}
		if !contains(got, "us_ssn") || !contains(got, "iban") {
			t.Fatalf("DefaultPatternNames(%q) = %v; must still fail closed to the region-listed patterns", region, got)
		}
	}
	s := newDefaultScrubber(t)
	in := "part V10.0 rev B01.2A ship"
	out, stats, err := s.Apply(context.Background(), []Row{makeStringRow("n", in)}, PolicyMeta{Region: "emea"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; got != in {
		t.Fatalf("unrecognised region redacted business identifiers: got %q want %q", got, in)
	}
	if stats.RowsScrubbed != 0 {
		t.Fatalf("RowsScrubbed = %d, want 0", stats.RowsScrubbed)
	}
	out, _, err = s.Apply(context.Background(), []Row{makeStringRow("n", "dx J45.909 noted")}, PolicyMeta{
		Region:           "emea",
		ScrubberPatterns: []string{"icd10"},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if strings.Contains(out[0].Columns[0].Value.StringVal, "J45.909") {
		t.Fatal("explicit ScrubberPatterns opt-in no longer enables icd10")
	}
}

func TestScrubber_DefaultRegion_CanonicalisesProviderStrings(t *testing.T) {
	t.Parallel()
	for _, region := range []string{"us-east-1", "US", " us ", "us-gov-west-1"} {
		names := DefaultPatternNames(region)
		if !contains(names, "us_ssn") {
			t.Fatalf("DefaultPatternNames(%q) = %v; want it to resolve to the us set (with us_ssn)", region, names)
		}
	}
	if contains(DefaultPatternNames("eu-west-1"), "us_ssn") {
		t.Fatal("DefaultPatternNames(\"eu-west-1\") must not include us_ssn")
	}
}

func TestScrubber_Apply_RedactsSSN_InUSRegion(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	rows := []Row{makeStringRow("notes", "ssn 123-45-6789 trailing")}
	out, stats, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "us"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if !strings.Contains(got, "[REDACTED:us_ssn]") {
		t.Fatalf("output %q missing redacted marker", got)
	}
	if strings.Contains(got, "123-45-6789") {
		t.Fatalf("output %q still contains original SSN", got)
	}
	if stats.RowsScrubbed != 1 {
		t.Fatalf("RowsScrubbed = %d, want 1", stats.RowsScrubbed)
	}
}

func TestScrubber_Apply_RedactsBareNineDigitSSN_InUSRegion(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	rows := []Row{makeStringRow("notes", "ssn 123456789 trailing")}
	out, stats, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "us"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if !strings.Contains(got, "[REDACTED:us_ssn]") {
		t.Fatalf("output %q missing redacted marker for bare SSN", got)
	}
	if strings.Contains(got, "123456789") {
		t.Fatalf("output %q still contains original bare SSN", got)
	}
	if stats.RowsScrubbed != 1 {
		t.Fatalf("RowsScrubbed = %d, want 1", stats.RowsScrubbed)
	}
}

func TestScrubber_Apply_DoesNotMutateInputRows(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	in := []Row{makeStringRow("notes", "ssn 123-45-6789 here")}
	snapshot := in[0].Copy()
	if _, _, err := s.Apply(context.Background(), in, PolicyMeta{Region: "us"}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := in[0].Columns[0].Value.StringVal; got != snapshot.Columns[0].Value.StringVal {
		t.Fatalf("input mutated: got %q, want %q", got, snapshot.Columns[0].Value.StringVal)
	}
}

func TestScrubber_Apply_NonStringColumns_PassThrough(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	row := Row{Columns: []Column{
		{Name: "count", Kind: KindInt64, Value: Value{Int64Val: 42}},
		{Name: "active", Kind: KindBool, Value: Value{BoolVal: true}},
	}}
	out, stats, err := s.Apply(context.Background(), []Row{row}, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out[0].Columns) != 2 {
		t.Fatalf("dropped columns: %v", out[0].Columns)
	}
	if stats.RowsScrubbed != 0 {
		t.Fatalf("RowsScrubbed = %d, want 0", stats.RowsScrubbed)
	}
}

func TestScrubber_Apply_MultipleMatches_OnSingleColumn_AllRedacted(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	rows := []Row{makeStringRow("notes", "a alice@x.io and bob@y.io")}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if strings.Contains(got, "alice@") || strings.Contains(got, "bob@") {
		t.Fatalf("output %q still contains email locals", got)
	}
}

func TestScrubber_Apply_CustomOverride_ReplacesDefault(t *testing.T) {
	t.Parallel()
	customEmail := Pattern{
		Name:    "email",
		Regions: []string{"global"},
		Regex:   regexp.MustCompile(`EMAIL`),
	}
	base := DefaultPatterns()
	merged := mergePatterns(base, []Pattern{customEmail})
	s := NewScrubber(merged, scrubberTestDeadline)

	rows := []Row{makeStringRow("notes", "see EMAIL not alice@example.com")}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if !strings.Contains(got, "[REDACTED:email]") {
		t.Fatalf("custom pattern did not fire: %q", got)
	}
	if !strings.Contains(got, "alice@example.com") {
		t.Fatalf("default pattern still fired: %q", got)
	}
}

func TestScrubber_Apply_ExplicitPatternList_OverridesRegionDefault(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	rows := []Row{makeStringRow("notes", "ssn 123-45-6789 and email a@b.io")}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		Region:           "us",
		ScrubberPatterns: []string{"email"},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if !strings.Contains(got, "[REDACTED:email]") {
		t.Fatalf("email pattern did not fire: %q", got)
	}
	if !strings.Contains(got, "123-45-6789") {
		t.Fatalf("SSN was redacted despite explicit list omitting it: %q", got)
	}
}

func TestScrubber_Apply_EmptyExplicitList_FallsBackToRegionDefaults(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	rows := []Row{makeStringRow("notes", "ssn 123-45-6789 and email a@b.io")}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		Region:           "us",
		ScrubberPatterns: []string{},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if !strings.Contains(got, "[REDACTED:us_ssn]") {
		t.Errorf("empty ScrubberPatterns bypassed SSN redaction: %q", got)
	}
	if !strings.Contains(got, "[REDACTED:email]") {
		t.Errorf("empty ScrubberPatterns bypassed email redaction: %q", got)
	}
	if strings.Contains(got, "123-45-6789") {
		t.Errorf("raw SSN survived empty-list bypass attack: %q", got)
	}
}

func TestScrubber_Apply_UnknownPatternName_ReturnsTypedError(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	rows := []Row{makeStringRow("notes", "anything")}
	_, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		ScrubberPatterns: []string{"never-defined"},
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.INVALID_QUERY {
		t.Fatalf("err = %v, want INVALID_QUERY *core.Error", err)
	}
}

func TestScrubber_Apply_ScrubText_RunsFullCatalogueRegardlessOfRegion(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	body := "Caller verified identity with SSN 123-45-6789. Refund issued to IBAN GB29NWBK60161331926819. Diagnosis code J45.909 noted."
	rows := []Row{makeStringRow("body", body)}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		Region: "us",
		Rules:  []RedactionRule{{Column: "body", Action: ActionScrubText}},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	for _, marker := range []string{"[REDACTED:us_ssn]", "[REDACTED:iban]", "[REDACTED:icd10]"} {
		if !strings.Contains(got, marker) {
			t.Errorf("output %q missing %s", got, marker)
		}
	}
	for _, raw := range []string{"123-45-6789", "GB29NWBK60161331926819", "J45.909"} {
		if strings.Contains(got, raw) {
			t.Errorf("output %q still contains raw value %q", got, raw)
		}
	}
	for _, prose := range []string{"Caller verified identity with SSN", "Refund issued to IBAN", "Diagnosis code", "noted."} {
		if !strings.Contains(got, prose) {
			t.Errorf("output %q lost surrounding prose %q", got, prose)
		}
	}
}

func TestScrubber_Apply_NoScrubTextAnnotation_ICD10SurvivesUnchanged(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	in := "Diagnosis code J45.909 noted."
	rows := []Row{makeStringRow("body", in)}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "us"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; got != in {
		t.Fatalf("output = %q, want unchanged %q", got, in)
	}
}

func TestScrubber_Apply_ScrubText_NumericColumn_NoOp(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	row := Row{Columns: []Column{
		{Name: "claim_amount", Kind: KindInt64, Value: Value{Int64Val: 123456789}},
	}}
	out, stats, err := s.Apply(context.Background(), []Row{row}, PolicyMeta{
		Region: "us",
		Rules:  []RedactionRule{{Column: "claim_amount", Action: ActionScrubText}},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if out[0].Columns[0].Value.Int64Val != 123456789 {
		t.Fatalf("numeric column changed: %+v", out[0].Columns[0])
	}
	if stats.RowsScrubbed != 0 {
		t.Fatalf("RowsScrubbed = %d, want 0", stats.RowsScrubbed)
	}
}

func TestScrubber_Apply_ScrubText_PatternOrderStableAcrossRuns(t *testing.T) {
	t.Parallel()
	zWide := Pattern{Name: "z_wide", Regions: []string{"global"}, Regex: regexp.MustCompile(`\d{6}`)}
	mNarrow := Pattern{Name: "m_narrow", Regions: []string{"global"}, Regex: regexp.MustCompile(`\d{3}`)}
	s := NewScrubber(append(DefaultPatterns(), zWide, mNarrow), scrubberTestDeadline)

	rows := []Row{makeStringRow("body", "code 123456 end")}
	meta := PolicyMeta{
		Region: "global",
		Rules:  []RedactionRule{{Column: "body", Action: ActionScrubText}},
	}
	want := "code [REDACTED:m_narrow][REDACTED:m_narrow] end"
	for i := 0; i < 25; i++ {
		out, _, err := s.Apply(context.Background(), rows, meta)
		if err != nil {
			t.Fatalf("Apply (iteration %d): %v", i, err)
		}
		if got := out[0].Columns[0].Value.StringVal; got != want {
			t.Fatalf("iteration %d: output = %q, want %q", i, got, want)
		}
	}
}

func TestScrubber_Apply_ContextCancel_BeforeApply_ReturnsContextErr(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := s.Apply(ctx, []Row{makeStringRow("n", "x")}, PolicyMeta{Region: "global"})
	if err == nil {
		t.Fatal("expected context error, got nil")
	}
}

func TestScrubber_Apply_PerRowDeadline_Enforced(t *testing.T) {
	t.Parallel()
	slow := Pattern{
		Name:    "slow",
		Regions: []string{"global"},
		Regex:   regexp.MustCompile(`X`),
		Validator: func(string) bool {
			time.Sleep(20 * time.Millisecond)
			return true
		},
	}
	s := NewScrubber([]Pattern{slow}, 5*time.Millisecond)
	rows := []Row{makeStringRow("notes", "X X X X X")}
	_, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		Region:           "global",
		ScrubberPatterns: []string{"slow"},
	})
	if err == nil {
		t.Fatal("expected deadline error, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("err = %v, want QUERY_TIMEOUT *core.Error", err)
	}
}

func TestScrubber_Apply_SurroundingText_NotModifiedOutsideMatches(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	in := "before alice@example.com after"
	out, _, err := s.Apply(context.Background(), []Row{makeStringRow("n", in)}, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if !strings.HasPrefix(got, "before ") {
		t.Fatalf("prefix mutated: %q", got)
	}
	if !strings.HasSuffix(got, " after") {
		t.Fatalf("suffix mutated: %q", got)
	}
}

func TestScrubber_Apply_NilValidator_RegexAlone(t *testing.T) {
	t.Parallel()
	letter := Pattern{
		Name:    "letter",
		Regions: []string{"global"},
		Regex:   regexp.MustCompile(`a`),
	}
	s := NewScrubber([]Pattern{letter}, scrubberTestDeadline)
	rows := []Row{makeStringRow("n", "aaa")}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		Region:           "global",
		ScrubberPatterns: []string{"letter"},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; strings.Contains(got, "a") {
		t.Fatalf("expected no 'a' remaining: %q", got)
	}
}

func TestScrubber_Apply_ConcurrentApply_NoRace(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rows := []Row{makeStringRow("n", "alice@x.io 192.0.2.1")}
			if _, _, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "global"}); err != nil {
				t.Errorf("Apply: %v", err)
			}
		}()
	}
	wg.Wait()
}

func TestScrubber_New_ZeroDeadline_UsesFallback(t *testing.T) {
	t.Parallel()
	s := NewScrubber(DefaultPatterns(), 0)
	if s.deadline <= 0 {
		t.Fatalf("deadline = %v; want positive fallback", s.deadline)
	}
}

func TestScrubber_New_DuplicatePatternName_LastWins(t *testing.T) {
	t.Parallel()
	a := Pattern{Name: "x", Regions: []string{"global"}, Regex: regexp.MustCompile(`A`)}
	b := Pattern{Name: "x", Regions: []string{"global"}, Regex: regexp.MustCompile(`B`)}
	s := NewScrubber([]Pattern{a, b}, scrubberTestDeadline)
	rows := []Row{makeStringRow("n", "AB")}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{
		Region:           "global",
		ScrubberPatterns: []string{"x"},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if strings.Contains(got, "B") {
		t.Fatalf("second pattern did not win: %q", got)
	}
	if !strings.Contains(got, "A") {
		t.Fatalf("first pattern unexpectedly still active: %q", got)
	}
}

func TestScrubber_Apply_EmptyStringColumn_PassThrough(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	row := Row{Columns: []Column{{Name: "notes", Kind: KindString, Value: Value{StringVal: ""}}}}
	out, stats, err := s.Apply(context.Background(), []Row{row}, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; got != "" {
		t.Fatalf("output mutated: %q", got)
	}
	if stats.RowsScrubbed != 0 {
		t.Fatalf("RowsScrubbed = %d, want 0", stats.RowsScrubbed)
	}
}

func TestScrubber_Apply_NullColumn_PassThrough(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	row := Row{Columns: []Column{{Name: "notes", Kind: KindString, Value: Value{IsNull: true}}}}
	out, _, err := s.Apply(context.Background(), []Row{row}, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !out[0].Columns[0].Value.IsNull {
		t.Fatalf("null bit lost in pass-through")
	}
}

func TestDefaultPatternNames_EmptyRegion_FallsBackToGlobal(t *testing.T) {
	t.Parallel()
	got := DefaultPatternNames("")
	want := DefaultPatternNames("global")
	if !equalStringSet(got, want) {
		t.Fatalf("empty region = %v; want global %v", got, want)
	}
}

func TestLuhnValid_Cases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want bool
	}{
		{"4111111111111111", true},
		{"4111-1111-1111-1111", true},
		{"4111 1111 1111 1112", false},
		{"4111", false},
		{"4111111111111111111111", false},
		{"4111A1111111111", false},
	}
	for _, c := range cases {
		c := c
		t.Run(c.in, func(t *testing.T) {
			t.Parallel()
			if got := luhnValid(c.in); got != c.want {
				t.Fatalf("luhnValid(%q) = %v, want %v", c.in, got, c.want)
			}
		})
	}
}

func TestIpv4Valid_Cases(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want bool
	}{
		{"192.0.2.1", true},
		{"0.0.0.0", true},
		{"255.255.255.255", true},
		{"999.0.0.1", false},
		{"1.2.3", false},
		{"1.2.3.4.5", false},
		{".0.0.0", false},
		{"1.2.3.4567", false},
		{"a.b.c.d", false},
	}
	for _, c := range cases {
		c := c
		t.Run(c.in, func(t *testing.T) {
			t.Parallel()
			if got := ipv4Valid(c.in); got != c.want {
				t.Fatalf("ipv4Valid(%q) = %v, want %v", c.in, got, c.want)
			}
		})
	}
}

func TestDeadlineError_PassesThroughNonDeadlineErrors(t *testing.T) {
	t.Parallel()
	got := deadlineError(context.Canceled)
	if got != context.Canceled {
		t.Fatalf("deadlineError(Canceled) = %v, want context.Canceled", got)
	}
}

func TestScrubber_Apply_EmptyInput_NoError(t *testing.T) {
	t.Parallel()
	s := newDefaultScrubber(t)
	out, stats, err := s.Apply(context.Background(), nil, PolicyMeta{Region: "global"})
	if err != nil {
		t.Fatalf("Apply(nil): %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("out = %v, want empty", out)
	}
	if stats.RowsScrubbed != 0 || stats.RowsDropped != 0 || len(stats.ColumnsRedacted) != 0 || stats.BytesProcessed != 0 {
		t.Fatalf("stats = %+v, want zero", stats)
	}
}

func makeStringRow(name, value string) Row {
	return Row{Columns: []Column{
		{Name: name, Kind: KindString, Value: Value{StringVal: value}},
	}}
}

func contains(haystack []string, needle string) bool {
	for _, h := range haystack {
		if h == needle {
			return true
		}
	}
	return false
}

func equalStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, s := range a {
		seen[s]++
	}
	for _, s := range b {
		seen[s]--
		if seen[s] < 0 {
			return false
		}
	}
	return true
}

func mergePatterns(base, overrides []Pattern) []Pattern {
	idx := make(map[string]Pattern, len(base)+len(overrides))
	for _, p := range base {
		idx[p.Name] = p
	}
	for _, p := range overrides {
		idx[p.Name] = p
	}
	out := make([]Pattern, 0, len(idx))
	for _, p := range idx {
		out = append(out, p)
	}
	return out
}
