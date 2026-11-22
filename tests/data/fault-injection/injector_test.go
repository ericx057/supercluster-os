package faultinjection

import (
	"errors"
	"testing"
)

func TestAction_StringRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		action Action
		name   string
	}{
		{ActionPass, "pass"},
		{ActionError, "error"},
		{ActionPanic, "panic"},
		{ActionDelay, "delay"},
		{ActionCancel, "cancel"},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := c.action.String()
			if got != c.name {
				t.Fatalf("Action(%d).String() = %q, want %q", c.action, got, c.name)
			}
			parsed, err := ParseAction(c.name)
			if err != nil {
				t.Fatalf("ParseAction(%q) returned err=%v", c.name, err)
			}
			if parsed != c.action {
				t.Fatalf("ParseAction(%q) = %d, want %d", c.name, parsed, c.action)
			}
		})
	}
}

func TestAction_UnspecifiedString(t *testing.T) {
	t.Parallel()
	if got := ActionUnspecified.String(); got != "unspecified" {
		t.Fatalf("ActionUnspecified.String() = %q, want %q", got, "unspecified")
	}
}

func TestParseAction_Invalid(t *testing.T) {
	t.Parallel()
	cases := []string{"", "bogus", "PASS", "no-op"}
	for _, in := range cases {
		in := in
		t.Run(in, func(t *testing.T) {
			t.Parallel()
			_, err := ParseAction(in)
			if err == nil {
				t.Fatalf("ParseAction(%q) returned nil error", in)
			}
			if !errors.Is(err, ErrInvalidAction) {
				t.Fatalf("ParseAction(%q) err = %v, want errors.Is(..., ErrInvalidAction)", in, err)
			}
		})
	}
}

func TestAction_IntegerStability(t *testing.T) {
	t.Parallel()
	cases := []struct {
		got  Action
		want int
	}{
		{ActionUnspecified, 0},
		{ActionPass, 1},
		{ActionError, 2},
		{ActionPanic, 3},
		{ActionDelay, 4},
		{ActionCancel, 5},
	}
	for _, c := range cases {
		if int(c.got) != c.want {
			t.Fatalf("Action integer for %v = %d, want %d", c.got, int(c.got), c.want)
		}
	}
}
