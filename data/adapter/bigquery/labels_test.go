package bigquery

import (
	"strings"
	"testing"
)

func TestBuildLabels_HappyPath(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "acme", AgentID: "a1", Role: "reader"}, nil)

	want := map[string]string{
		"tenant_id": "acme",
		"agent_id":  "a1",
		"role":      "reader",
	}
	assertLabelsEqual(t, want, got)
}

func TestBuildLabels_UppercaseSanitized(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "ACME", AgentID: "A1", Role: "READER"}, nil)

	if got["tenant_id"] != "acme" {
		t.Fatalf("tenant_id = %q, want %q", got["tenant_id"], "acme")
	}
	if got["agent_id"] != "a1" {
		t.Fatalf("agent_id = %q, want %q", got["agent_id"], "a1")
	}
	if got["role"] != "reader" {
		t.Fatalf("role = %q, want %q", got["role"], "reader")
	}
}

func TestBuildLabels_LongValueTruncated(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", 80)

	got := buildLabels(labelCaller{TenantID: long, AgentID: "a1", Role: "reader"}, nil)

	if len(got["tenant_id"]) != maxLabelLen {
		t.Fatalf("tenant_id length = %d, want %d", len(got["tenant_id"]), maxLabelLen)
	}
	if got["tenant_id"] != strings.Repeat("a", maxLabelLen) {
		t.Fatalf("tenant_id = %q, want 63 'a' chars", got["tenant_id"])
	}
}

func TestBuildLabels_IllegalCharsReplaced(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "acme!@#corp", AgentID: "a1", Role: "reader"}, nil)

	want := "acme___corp"
	if got["tenant_id"] != want {
		t.Fatalf("tenant_id = %q, want %q", got["tenant_id"], want)
	}
}

func TestBuildLabels_EmptyTenant(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{AgentID: "a1", Role: "reader"}, nil)

	if _, ok := got["tenant_id"]; ok {
		t.Fatalf("tenant_id present in labels = %v, expected absent", got)
	}
	if got["agent_id"] != "a1" {
		t.Fatalf("agent_id = %q, want %q", got["agent_id"], "a1")
	}
	if got["role"] != "reader" {
		t.Fatalf("role = %q, want %q", got["role"], "reader")
	}
}

func TestBuildLabels_EmptyAgent(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "acme", Role: "reader"}, nil)

	if _, ok := got["agent_id"]; ok {
		t.Fatalf("agent_id present in labels = %v, expected absent", got)
	}
}

func TestBuildLabels_EmptyRole(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "acme", AgentID: "a1"}, nil)

	if _, ok := got["role"]; ok {
		t.Fatalf("role present in labels = %v, expected absent", got)
	}
}

func TestBuildLabels_MergeWithUserExtras(t *testing.T) {
	t.Parallel()

	c := labelCaller{TenantID: "acme", AgentID: "a1", Role: "reader"}
	extra := map[string]string{
		"team":      "data",
		"tenant_id": "hacked",
	}

	got := buildLabels(c, extra)

	if got["tenant_id"] != "acme" {
		t.Fatalf("tenant_id = %q, want %q (system labels must win)", got["tenant_id"], "acme")
	}
	if got["team"] != "data" {
		t.Fatalf("team = %q, want %q", got["team"], "data")
	}
}

func TestBuildLabels_SanitizeUserExtras(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "acme"}, map[string]string{
		"TEAM": "Data",
	})

	if got["team"] != "data" {
		t.Fatalf("team = %q, want %q", got["team"], "data")
	}
	if _, present := got["TEAM"]; present {
		t.Fatalf("uppercase key TEAM should not be present: %v", got)
	}
}

func TestBuildLabels_NilExtras(t *testing.T) {
	t.Parallel()

	got := buildLabels(labelCaller{TenantID: "acme", AgentID: "a1", Role: "reader"}, nil)

	if len(got) != 3 {
		t.Fatalf("len(labels) = %d, want %d", len(got), 3)
	}
}

func TestBuildLabels_TotalCapped(t *testing.T) {
	t.Parallel()

	extra := make(map[string]string, 100)
	for i := 0; i < 100; i++ {
		extra[labelKeyN(i)] = "v"
	}

	c := labelCaller{TenantID: "acme", AgentID: "a1", Role: "reader"}
	got := buildLabels(c, extra)

	if len(got) > maxLabels {
		t.Fatalf("len(labels) = %d, want <= %d", len(got), maxLabels)
	}
	if got["tenant_id"] != "acme" {
		t.Fatalf("tenant_id dropped under cap pressure: %v", got)
	}
	if got["agent_id"] != "a1" {
		t.Fatalf("agent_id dropped under cap pressure: %v", got)
	}
	if got["role"] != "reader" {
		t.Fatalf("role dropped under cap pressure: %v", got)
	}
}

func TestBuildLabels_ImmutableExtras(t *testing.T) {
	t.Parallel()

	extra := map[string]string{
		"TEAM":      "Data",
		"tenant_id": "hacked",
	}
	snapshot := map[string]string{
		"TEAM":      "Data",
		"tenant_id": "hacked",
	}

	_ = buildLabels(labelCaller{TenantID: "acme"}, extra)

	if len(extra) != len(snapshot) {
		t.Fatalf("extras length mutated: got %d, want %d", len(extra), len(snapshot))
	}
	for k, v := range snapshot {
		if extra[k] != v {
			t.Fatalf("extras[%q] mutated: got %q, want %q", k, extra[k], v)
		}
	}
}

func TestSanitizeLabel(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty", in: "", want: ""},
		{name: "single_upper", in: "A", want: "a"},
		{name: "already_legal", in: "abc-123_x", want: "abc-123_x"},
		{name: "punctuation", in: "ab!c@d#", want: "ab_c_d_"},
		{name: "space", in: "ab c", want: "ab_c"},
		{name: "truncate", in: strings.Repeat("x", 100), want: strings.Repeat("x", maxLabelLen)},
		{name: "mixed_case_with_dash", in: "Team-DATA", want: "team-data"},
		{name: "unicode_replaced", in: "café", want: "caf_"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sanitizeLabel(tc.in)
			if got != tc.want {
				t.Fatalf("sanitizeLabel(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func assertLabelsEqual(t *testing.T, want, got map[string]string) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("labels length = %d, want %d (got=%v)", len(got), len(want), got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("labels[%q] = %q, want %q", k, got[k], v)
		}
	}
}

func labelKeyN(i int) string {
	const digits = "0123456789abcdefghijklmnopqrstuvwxyz"
	if i < len(digits) {
		return "k_" + string(digits[i])
	}
	return "k_" + string(digits[i/len(digits)]) + string(digits[i%len(digits)])
}
