package lineage

import (
	"errors"
	"regexp"
	"strings"
	"testing"
)

var canonicalV4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestNewResultID_FormatAndVersion(t *testing.T) {
	id, err := NewResultID()
	if err != nil {
		t.Fatalf("NewResultID: unexpected error: %v", err)
	}
	s := id.String()
	if len(s) != 36 {
		t.Fatalf("len(NewResultID) = %d, want 36 (id=%q)", len(s), s)
	}
	if !canonicalV4Re.MatchString(s) {
		t.Fatalf("NewResultID = %q, does not match canonical v4 pattern", s)
	}
	if s[14] != '4' {
		t.Fatalf("version nibble = %q, want '4'", s[14])
	}
	switch s[19] {
	case '8', '9', 'a', 'b':
	default:
		t.Fatalf("variant nibble = %q, want one of 8/9/a/b", s[19])
	}
	if s != strings.ToLower(s) {
		t.Fatalf("NewResultID = %q, expected lowercase", s)
	}
}

func TestNewResultID_Uniqueness(t *testing.T) {
	const n = 1000
	seen := make(map[ResultID]struct{}, n)
	for i := 0; i < n; i++ {
		id, err := NewResultID()
		if err != nil {
			t.Fatalf("NewResultID[%d]: %v", i, err)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("NewResultID collision at i=%d: %q", i, id)
		}
		seen[id] = struct{}{}
	}
}

func TestParseResultID_AcceptsValidV4(t *testing.T) {
	id, err := NewResultID()
	if err != nil {
		t.Fatalf("NewResultID: %v", err)
	}
	got, err := ParseResultID(id.String())
	if err != nil {
		t.Fatalf("ParseResultID(%q): unexpected error: %v", id, err)
	}
	if got != id {
		t.Fatalf("ParseResultID round-trip = %q, want %q", got, id)
	}
}

func TestParseResultID_Rejects(t *testing.T) {
	tests := []struct {
		name string
		in   string
	}{
		{"empty", ""},
		{"too short (35 chars)", "550e8400-e29b-41d4-a716-44665544000"},
		{"too long (37 chars)", "550e8400-e29b-41d4-a716-4466554400000"},
		{"v1 instead of v4", "550e8400-e29b-11d4-a716-446655440000"},
		{"v3 instead of v4", "550e8400-e29b-31d4-a716-446655440000"},
		{"v5 instead of v4", "550e8400-e29b-51d4-a716-446655440000"},
		{"uppercase hex", "550E8400-E29B-41D4-A716-446655440000"},
		{"mixed case hex", "550e8400-E29b-41d4-a716-446655440000"},
		{"non-hex character g", "550e8400-e29b-41d4-a716-44665544000g"},
		{"non-hex character z", "z50e8400-e29b-41d4-a716-446655440000"},
		{"bad variant (c)", "550e8400-e29b-41d4-c716-446655440000"},
		{"bad variant (0)", "550e8400-e29b-41d4-0716-446655440000"},
		{"missing dashes", "550e8400e29b41d4a716446655440000xxxx"},
		{"wrong dash positions", "550e8-400e29b-41d4-a716-446655440000"},
		{"all whitespace", strings.Repeat(" ", 36)},
		{"leading whitespace", " 550e8400-e29b-41d4-a716-446655440000"},
		{"trailing newline", "550e8400-e29b-41d4-a716-446655440000\n"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseResultID(tc.in)
			if err == nil {
				t.Fatalf("ParseResultID(%q) = nil error, want failure", tc.in)
			}
			if !errors.Is(err, ErrInvalidResultID) {
				t.Fatalf("ParseResultID(%q) err = %v, want errors.Is ErrInvalidResultID", tc.in, err)
			}
		})
	}
}

func TestResultID_Validate_ForwardsToParse(t *testing.T) {
	tests := []struct {
		name    string
		in      ResultID
		wantErr bool
	}{
		{"valid generated v4", mustNewID(t), false},
		{"empty string", ResultID(""), true},
		{"v1 uuid", ResultID("550e8400-e29b-11d4-a716-446655440000"), true},
		{"uppercase v4", ResultID("550E8400-E29B-41D4-A716-446655440000"), true},
		{"truncated", ResultID("550e8400-e29b-41d4-a716-44665544000"), true},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			err := tc.in.Validate()
			gotErr := err != nil
			if gotErr != tc.wantErr {
				t.Fatalf("Validate(%q) err = %v, wantErr=%v", tc.in, err, tc.wantErr)
			}
			if tc.wantErr && !errors.Is(err, ErrInvalidResultID) {
				t.Fatalf("Validate(%q) err = %v, want errors.Is ErrInvalidResultID", tc.in, err)
			}
		})
	}
}

func TestResultID_String_ReturnsUnderlying(t *testing.T) {
	const s = "550e8400-e29b-41d4-a716-446655440000"
	id := ResultID(s)
	if got := id.String(); got != s {
		t.Fatalf("ResultID.String() = %q, want %q", got, s)
	}
}

func mustNewID(t *testing.T) ResultID {
	t.Helper()
	id, err := NewResultID()
	if err != nil {
		t.Fatalf("mustNewID: %v", err)
	}
	return id
}
