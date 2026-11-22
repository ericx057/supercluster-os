package deployenv

import "testing"

func TestIsProduction(t *testing.T) {
	for _, tt := range []struct {
		raw  string
		want bool
	}{
		{"production", true},
		{"Production", true},
		{"PRODUCTION", true},
		{"ProDuCtIoN", true},
		{" production", true},
		{"production ", true},
		{"\tproduction\n", true},
		{"prod", true},
		{"PROD", true},

		{"\ufeffproduction", true},
		{"production\ufeff", true},
		{"\u200bproduction", true},
		{"produc\u200btion", false}, // interior ZWSP is a different string
		{"\"production\"", true},
		{"'production'", true},
		{"\"prod\"", true},
		{"\u00a0production", true},
		{"production\r\n", true},
		// A lone quote is not a quoted value.
		{"\"production", false},
		{"production\"", false},
		{"'production\"", false},
		{"", false},
		{"staging", false},
		{"stage", false},
		{"dev", false},
		{"development", false},
		{"test", false},
		{"production-like", false},
		{"preproduction", false},
		{"nonproduction", false},
	} {
		if got := IsProduction(tt.raw); got != tt.want {
			t.Errorf("IsProduction(%q) = %v, want %v", tt.raw, got, tt.want)
		}
	}
}
