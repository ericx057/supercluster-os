package bigquery

import (
	"math/big"
	"testing"
	"time"

	"cloud.google.com/go/civil"
)

func TestNormalizeBQValue(t *testing.T) {
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name string
		in   any
		want any
	}{
		{"int", int64(7), int64(7)},
		{"float", 1.5, 1.5},
		{"string", "s", "s"},
		{"bool", true, true},
		{"timestamp", ts, ts},
		{"null", nil, nil},
		{"date", civil.Date{Year: 2026, Month: 1, Day: 2}, time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"datetime", civil.DateTimeOf(ts), ts},
		{"time", civil.Time{Hour: 3, Minute: 4, Second: 5}, "03:04:05"},
		{"numeric", big.NewRat(5, 2), "2.5"},
		{"numeric int", big.NewRat(4, 1), "4"},
	}
	for _, tc := range cases {
		if got := normalizeBQValue(tc.in); got != tc.want {
			t.Errorf("%s: got %#v, want %#v", tc.name, got, tc.want)
		}
	}
}
