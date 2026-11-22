package core_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestSensitivityHasExactlyFourValues(t *testing.T) {
	t.Parallel()
	if int(core.SensitivityPublic) != 0 {
		t.Errorf("SensitivityPublic = %d; want 0", int(core.SensitivityPublic))
	}
	if int(core.SensitivityInternal) != 1 {
		t.Errorf("SensitivityInternal = %d; want 1", int(core.SensitivityInternal))
	}
	if int(core.SensitivityConfidential) != 2 {
		t.Errorf("SensitivityConfidential = %d; want 2", int(core.SensitivityConfidential))
	}
	if int(core.SensitivityRestricted) != 3 {
		t.Errorf("SensitivityRestricted = %d; want 3", int(core.SensitivityRestricted))
	}
}

func TestSensitivityOrderingIsAscendingSeverity(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		a    core.Sensitivity
		b    core.Sensitivity
		want bool
	}{
		{"restricted >= public", core.SensitivityRestricted, core.SensitivityPublic, true},
		{"restricted >= internal", core.SensitivityRestricted, core.SensitivityInternal, true},
		{"restricted >= confidential", core.SensitivityRestricted, core.SensitivityConfidential, true},
		{"restricted >= restricted", core.SensitivityRestricted, core.SensitivityRestricted, true},
		{"confidential >= internal", core.SensitivityConfidential, core.SensitivityInternal, true},
		{"confidential >= public", core.SensitivityConfidential, core.SensitivityPublic, true},
		{"internal >= public", core.SensitivityInternal, core.SensitivityPublic, true},
		{"public >= public", core.SensitivityPublic, core.SensitivityPublic, true},
		{"public !>= internal", core.SensitivityPublic, core.SensitivityInternal, false},
		{"internal !>= confidential", core.SensitivityInternal, core.SensitivityConfidential, false},
		{"confidential !>= restricted", core.SensitivityConfidential, core.SensitivityRestricted, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.a.AtLeast(tc.b); got != tc.want {
				t.Errorf("%v.AtLeast(%v) = %v; want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestSensitivityStringReturnsCanonicalName(t *testing.T) {
	t.Parallel()
	cases := []struct {
		s    core.Sensitivity
		want string
	}{
		{core.SensitivityPublic, "PUBLIC"},
		{core.SensitivityInternal, "INTERNAL"},
		{core.SensitivityConfidential, "CONFIDENTIAL"},
		{core.SensitivityRestricted, "RESTRICTED"},
		{core.Sensitivity(99), "UNKNOWN_SENSITIVITY"},
		{core.Sensitivity(-1), "UNKNOWN_SENSITIVITY"},
	}
	for _, tc := range cases {
		if got := tc.s.String(); got != tc.want {
			t.Errorf("Sensitivity(%d).String() = %q; want %q", int(tc.s), got, tc.want)
		}
	}
}

func TestParseSensitivityRoundTripsCanonicalNames(t *testing.T) {
	t.Parallel()
	good := map[string]core.Sensitivity{
		"PUBLIC":       core.SensitivityPublic,
		"INTERNAL":     core.SensitivityInternal,
		"CONFIDENTIAL": core.SensitivityConfidential,
		"RESTRICTED":   core.SensitivityRestricted,
	}
	for name, want := range good {
		got, ok := core.ParseSensitivity(name)
		if !ok {
			t.Errorf("ParseSensitivity(%q) ok=false; want ok=true", name)
		}
		if got != want {
			t.Errorf("ParseSensitivity(%q) = %v; want %v", name, got, want)
		}
	}
	bad := []string{"", "public", "garbage", "RESTRICTED ", "UNKNOWN_SENSITIVITY"}
	for _, name := range bad {
		got, ok := core.ParseSensitivity(name)
		if ok {
			t.Errorf("ParseSensitivity(%q) ok=true; want ok=false (got=%v)", name, got)
		}
		if got != core.Sensitivity(0) {
			t.Errorf("ParseSensitivity(%q) returned non-zero %v on failure; want zero", name, got)
		}
	}
}

func TestRedactionRuleHasExactlySevenValues(t *testing.T) {
	t.Parallel()
	cases := map[core.RedactionRule]int{
		core.RedactionNone:      0,
		core.RedactionHash:      1,
		core.RedactionMask:      2,
		core.RedactionNull:      3,
		core.RedactionDrop:      4,
		core.RedactionSummarise: 5,
		core.RedactionCustom:    6,
	}
	for r, n := range cases {
		if int(r) != n {
			t.Errorf("RedactionRule %s = %d; want %d", r, int(r), n)
		}
	}
}

func TestRedactionRuleStringReturnsCanonicalName(t *testing.T) {
	t.Parallel()
	cases := []struct {
		r    core.RedactionRule
		want string
	}{
		{core.RedactionNone, "NONE"},
		{core.RedactionHash, "HASH"},
		{core.RedactionMask, "MASK"},
		{core.RedactionNull, "NULL"},
		{core.RedactionDrop, "DROP"},
		{core.RedactionSummarise, "SUMMARISE"},
		{core.RedactionCustom, "CUSTOM"},
		{core.RedactionScrubText, "SCRUB_TEXT"},
		{core.RedactionRule(99), "UNKNOWN_REDACTION"},
		{core.RedactionRule(-1), "UNKNOWN_REDACTION"},
	}
	for _, tc := range cases {
		if got := tc.r.String(); got != tc.want {
			t.Errorf("RedactionRule(%d).String() = %q; want %q", int(tc.r), got, tc.want)
		}
	}
}

func TestParseRedactionRuleRoundTripsCanonicalNames(t *testing.T) {
	t.Parallel()
	good := map[string]core.RedactionRule{
		"NONE":       core.RedactionNone,
		"HASH":       core.RedactionHash,
		"MASK":       core.RedactionMask,
		"NULL":       core.RedactionNull,
		"DROP":       core.RedactionDrop,
		"SUMMARISE":  core.RedactionSummarise,
		"CUSTOM":     core.RedactionCustom,
		"SCRUB_TEXT": core.RedactionScrubText,
	}
	for name, want := range good {
		got, ok := core.ParseRedactionRule(name)
		if !ok {
			t.Errorf("ParseRedactionRule(%q) ok=false; want ok=true", name)
		}
		if got != want {
			t.Errorf("ParseRedactionRule(%q) = %v; want %v", name, got, want)
		}
	}
	bad := []string{"", "none", "garbage", "HASH ", "UNKNOWN_REDACTION"}
	for _, name := range bad {
		got, ok := core.ParseRedactionRule(name)
		if ok {
			t.Errorf("ParseRedactionRule(%q) ok=true; want ok=false (got=%v)", name, got)
		}
		if got != core.RedactionRule(0) {
			t.Errorf("ParseRedactionRule(%q) returned non-zero %v on failure; want zero", name, got)
		}
	}
}

func TestAnnotationValidateAcceptsZeroValue(t *testing.T) {
	t.Parallel()
	var a core.Annotation
	if err := a.Validate(); err != nil {
		t.Errorf("zero Annotation should validate; got %v", err)
	}
}

func TestAnnotationValidateAcceptsFullyPopulated(t *testing.T) {
	t.Parallel()
	a := core.Annotation{
		Description:          "user account email",
		Sensitivity:          core.SensitivityConfidential,
		Redaction:            core.RedactionHash,
		Tags:                 []string{"pii", "contact"},
		LineageHints:         []string{"derived from users.raw_email"},
		SuggestedSensitivity: core.SensitivityRestricted,
		SuggestedCategory:    "EMAIL",
		SuggestedConfidence:  0.92,
		SuggestedAt:          time.Unix(1700000000, 0).UTC(),
		SuggestionSource:     "builtin",
	}
	if err := a.Validate(); err != nil {
		t.Errorf("populated Annotation should validate; got %v", err)
	}
}

func TestAnnotationValidateRejectsUnknownSensitivity(t *testing.T) {
	t.Parallel()
	cases := []core.Sensitivity{core.Sensitivity(-1), core.Sensitivity(4), core.Sensitivity(99)}
	for _, s := range cases {
		a := core.Annotation{Sensitivity: s}
		if err := a.Validate(); err == nil {
			t.Errorf("Annotation{Sensitivity: %d} should be rejected; got nil", int(s))
		}
	}
}

func TestAnnotationValidateRejectsUnknownSuggestedSensitivity(t *testing.T) {
	t.Parallel()
	cases := []core.Sensitivity{core.Sensitivity(-1), core.Sensitivity(4), core.Sensitivity(99)}
	for _, s := range cases {
		a := core.Annotation{SuggestedSensitivity: s}
		if err := a.Validate(); err == nil {
			t.Errorf("Annotation{SuggestedSensitivity: %d} should be rejected; got nil", int(s))
		}
	}
}

func TestAnnotationValidateRejectsUnknownRedactionRule(t *testing.T) {
	t.Parallel()
	cases := []core.RedactionRule{core.RedactionRule(-1), core.RedactionRule(8), core.RedactionRule(99)}
	for _, r := range cases {
		a := core.Annotation{Redaction: r}
		if err := a.Validate(); err == nil {
			t.Errorf("Annotation{Redaction: %d} should be rejected; got nil", int(r))
		}
	}
}

func TestAnnotationValidateRejectsEmptyOrWhitespaceTag(t *testing.T) {
	t.Parallel()
	cases := [][]string{
		{""},
		{"valid", ""},
		{" "},
		{"\t"},
		{"valid", "  \t  "},
		{"valid", "\n"},
	}
	for _, tags := range cases {
		a := core.Annotation{Tags: tags}
		if err := a.Validate(); err == nil {
			t.Errorf("Annotation{Tags: %v} should be rejected; got nil", tags)
		}
	}
}

func TestAnnotationValidateRejectsConfidenceOutOfRange(t *testing.T) {
	t.Parallel()
	cases := []float64{-0.0001, -1, 1.0001, 2, 100}
	for _, c := range cases {
		a := core.Annotation{SuggestedConfidence: c}
		if err := a.Validate(); err == nil {
			t.Errorf("Annotation{SuggestedConfidence: %v} should be rejected; got nil", c)
		}
	}
}

func TestAnnotationValidateAcceptsBoundaryConfidence(t *testing.T) {
	t.Parallel()
	cases := []float64{0.0, 0.5, 1.0}
	for _, c := range cases {
		a := core.Annotation{SuggestedConfidence: c}
		if err := a.Validate(); err != nil {
			t.Errorf("Annotation{SuggestedConfidence: %v} rejected; want accepted (err=%v)", c, err)
		}
	}
}

func TestAnnotationJSONRoundTrip(t *testing.T) {
	t.Parallel()
	in := core.Annotation{
		Description:          "user email",
		Sensitivity:          core.SensitivityConfidential,
		Redaction:            core.RedactionHash,
		Tags:                 []string{"pii", "contact"},
		LineageHints:         []string{"users.email_raw"},
		SuggestedSensitivity: core.SensitivityRestricted,
		SuggestedCategory:    "EMAIL",
		SuggestedConfidence:  0.85,
		SuggestedAt:          time.Unix(1700000000, 0).UTC(),
		SuggestionSource:     "builtin",
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var out core.Annotation
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Errorf("round-trip mismatch:\n in=%+v\nout=%+v", in, out)
	}
}

func TestAnnotationJSONFieldNamesAreSnakeCase(t *testing.T) {
	t.Parallel()
	a := core.Annotation{
		Description:          "d",
		Sensitivity:          core.SensitivityInternal,
		Redaction:            core.RedactionMask,
		Tags:                 []string{"t"},
		LineageHints:         []string{"l"},
		SuggestedSensitivity: core.SensitivityConfidential,
		SuggestedCategory:    "c",
		SuggestedConfidence:  0.5,
		SuggestedAt:          time.Unix(1700000000, 0).UTC(),
		SuggestionSource:     "src",
	}
	b, err := json.Marshal(a)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	wantKeys := []string{
		`"description"`,
		`"sensitivity"`,
		`"redaction"`,
		`"tags"`,
		`"lineage_hints"`,
		`"suggested_sensitivity"`,
		`"suggested_category"`,
		`"suggested_confidence"`,
		`"suggested_at"`,
		`"suggestion_source"`,
	}
	for _, k := range wantKeys {
		if !strings.Contains(string(b), k) {
			t.Errorf("Annotation JSON missing key %s in %s", k, string(b))
		}
	}
}

func TestAnnotationIsRestricted(t *testing.T) {
	t.Parallel()
	cases := []struct {
		s    core.Sensitivity
		want bool
	}{
		{core.SensitivityPublic, false},
		{core.SensitivityInternal, false},
		{core.SensitivityConfidential, false},
		{core.SensitivityRestricted, true},
	}
	for _, tc := range cases {
		a := &core.Annotation{Sensitivity: tc.s}
		if got := a.IsRestricted(); got != tc.want {
			t.Errorf("Annotation{Sensitivity:%v}.IsRestricted()=%v; want %v", tc.s, got, tc.want)
		}
	}
}

func TestAnnotationHasSuggestion(t *testing.T) {
	t.Parallel()
	zero := &core.Annotation{}
	if zero.HasSuggestion() {
		t.Errorf("zero Annotation.HasSuggestion()=true; want false")
	}
	withTime := &core.Annotation{SuggestedAt: time.Unix(1700000000, 0).UTC()}
	if !withTime.HasSuggestion() {
		t.Errorf("Annotation with SuggestedAt.HasSuggestion()=false; want true")
	}
}

func TestSchemaObjectHasAnnotationField(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf(core.SchemaObject{})
	f, ok := rt.FieldByName("Annotation")
	if !ok {
		t.Fatal("SchemaObject missing Annotation field")
	}
	wantType := reflect.PtrTo(reflect.TypeOf(core.Annotation{}))
	if f.Type != wantType {
		t.Errorf("SchemaObject.Annotation type=%v; want %v", f.Type, wantType)
	}
	if !strings.Contains(string(f.Tag), `json:"annotation,omitempty"`) {
		t.Errorf("SchemaObject.Annotation tag=%q; want annotation,omitempty", string(f.Tag))
	}
}

func TestSchemaColumnHasAnnotationField(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf(core.SchemaColumn{})
	f, ok := rt.FieldByName("Annotation")
	if !ok {
		t.Fatal("SchemaColumn missing Annotation field")
	}
	wantType := reflect.PtrTo(reflect.TypeOf(core.Annotation{}))
	if f.Type != wantType {
		t.Errorf("SchemaColumn.Annotation type=%v; want %v", f.Type, wantType)
	}
	if !strings.Contains(string(f.Tag), `json:"annotation,omitempty"`) {
		t.Errorf("SchemaColumn.Annotation tag=%q; want annotation,omitempty", string(f.Tag))
	}
}

func TestSchemaObjectOmitsNilAnnotationFromJSON(t *testing.T) {
	t.Parallel()
	obj := core.SchemaObject{Name: "t", Kind: "table"}
	b, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(b), `"annotation"`) {
		t.Errorf("SchemaObject JSON with nil Annotation contains key: %s", string(b))
	}
}

func TestSchemaColumnOmitsNilAnnotationFromJSON(t *testing.T) {
	t.Parallel()
	col := core.SchemaColumn{Name: "n", DataType: "text"}
	b, err := json.Marshal(col)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(b), `"annotation"`) {
		t.Errorf("SchemaColumn JSON with nil Annotation contains key: %s", string(b))
	}
}

func TestAnnotationNilReceiverIsSafe(t *testing.T) {
	t.Parallel()
	var a *core.Annotation
	if a.IsRestricted() {
		t.Errorf("nil.IsRestricted() = true; want false")
	}
	if a.HasSuggestion() {
		t.Errorf("nil.HasSuggestion() = true; want false")
	}
	if err := a.Validate(); err != nil {
		t.Errorf("nil.Validate() = %v; want nil", err)
	}
}
