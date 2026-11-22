package faultinjection

import (
	"errors"
	"testing"
)

func TestSeamPoint_StringRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		point SeamPoint
		name  string
	}{
		{SeamConnect, "connect"},
		{SeamQueryStart, "query-start"},
		{SeamQueryMid, "query-mid"},
		{SeamQueryEnd, "query-end"},
		{SeamCancellation, "cancellation"},
		{SeamClose, "close"},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := c.point.String()
			if got != c.name {
				t.Fatalf("SeamPoint(%d).String() = %q, want %q", c.point, got, c.name)
			}
			parsed, err := ParseSeamPoint(c.name)
			if err != nil {
				t.Fatalf("ParseSeamPoint(%q) returned err=%v", c.name, err)
			}
			if parsed != c.point {
				t.Fatalf("ParseSeamPoint(%q) = %d, want %d", c.name, parsed, c.point)
			}
		})
	}
}

func TestSeamPoint_UnspecifiedString(t *testing.T) {
	t.Parallel()
	if got := SeamUnspecified.String(); got != "unspecified" {
		t.Fatalf("SeamUnspecified.String() = %q, want %q", got, "unspecified")
	}
}

func TestParseSeamPoint_Invalid(t *testing.T) {
	t.Parallel()
	cases := []string{"", "bogus", "QueryStart", "query_start"}
	for _, in := range cases {
		in := in
		t.Run(in, func(t *testing.T) {
			t.Parallel()
			_, err := ParseSeamPoint(in)
			if err == nil {
				t.Fatalf("ParseSeamPoint(%q) returned nil error", in)
			}
			if !errors.Is(err, ErrInvalidSeam) {
				t.Fatalf("ParseSeamPoint(%q) err = %v, want errors.Is(..., ErrInvalidSeam)", in, err)
			}
		})
	}
}

func TestSeamPoint_IntegerStability(t *testing.T) {
	t.Parallel()
	cases := []struct {
		got  SeamPoint
		want int
	}{
		{SeamUnspecified, 0},
		{SeamConnect, 1},
		{SeamQueryStart, 2},
		{SeamQueryMid, 3},
		{SeamQueryEnd, 4},
		{SeamCancellation, 5},
		{SeamClose, 6},
	}
	for _, c := range cases {
		if int(c.got) != c.want {
			t.Fatalf("SeamPoint integer for %v = %d, want %d", c.got, int(c.got), c.want)
		}
	}
}
