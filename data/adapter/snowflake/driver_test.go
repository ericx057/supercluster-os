package snowflake

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func TestAuthStrategy_String(t *testing.T) {
	cases := []struct {
		in   AuthStrategy
		want string
	}{
		{AuthKeyPair, "key_pair"},
		{AuthOAuth, "oauth"},
		{AuthPassword, "password"},
		{AuthStrategy(99), "unknown(99)"},
	}
	for _, tc := range cases {
		t.Run(tc.want, func(t *testing.T) {
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("String = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuthStrategyFromString(t *testing.T) {
	cases := []struct {
		in      string
		want    AuthStrategy
		wantErr bool
	}{
		{"key_pair", AuthKeyPair, false},
		{"oauth", AuthOAuth, false},
		{"password", AuthPassword, false},
		{"unknown", 0, true},
		{"", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			got, err := AuthStrategyFromString(tc.in)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestJobHandle_Methods(t *testing.T) {
	h := JobHandle{QueryID: "01b1a2c3-4567-89ab-cdef-0123456789ab"}
	if h.ID() != "01b1a2c3-4567-89ab-cdef-0123456789ab" {
		t.Fatalf("ID mismatch")
	}
	if h.Source() != "snowflake" {
		t.Fatalf("Source = %q, want snowflake", h.Source())
	}
	if h.IsZero() {
		t.Fatalf("non-empty handle reported IsZero")
	}
	if !(JobHandle{}).IsZero() {
		t.Fatalf("zero handle reported non-zero")
	}
}

func TestJobHandle_SatisfiesBaseInterface(t *testing.T) {
	var _ base.JobHandle = JobHandle{}
}

func TestAssertJobHandle_RejectsForeign(t *testing.T) {
	type otherHandle struct{ base.JobHandle }
	_, err := assertJobHandle(otherHandle{})
	if err == nil {
		t.Fatalf("expected rejection of foreign JobHandle")
	}
}

func TestAssertJobHandle_AcceptsLocal(t *testing.T) {
	in := JobHandle{QueryID: "x"}
	out, err := assertJobHandle(in)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out != in {
		t.Fatalf("round-trip mismatch")
	}
}

func TestAuthStrategyFromString_EmptyHasClearError(t *testing.T) {
	_, err := AuthStrategyFromString("")
	if err == nil {
		t.Fatalf("expected error on empty input")
	}
	if !contains(err.Error(), "empty") {
		t.Fatalf("err = %q, want message containing 'empty'", err.Error())
	}
}

func TestAssertJobHandle_ForeignErrorIncludesType(t *testing.T) {
	type otherHandle struct{ base.JobHandle }
	_, err := assertJobHandle(otherHandle{})
	if err == nil {
		t.Fatalf("expected error")
	}
	if !contains(err.Error(), "otherHandle") {
		t.Fatalf("err = %q, want message naming the concrete type", err.Error())
	}
}

func contains(s, sub string) bool {
	if sub == "" {
		return true
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
