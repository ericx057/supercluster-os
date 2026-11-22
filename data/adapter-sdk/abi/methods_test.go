package abi_test

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
)

func TestMethodIDsStable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		method abi.Method
		wantID uint8
	}{
		{"Connect", abi.MethodConnect, 1},
		{"Ping", abi.MethodPing, 2},
		{"HealthCheck", abi.MethodHealthCheck, 3},
		{"Close", abi.MethodClose, 4},
		{"Introspect", abi.MethodIntrospect, 5},
		{"Query", abi.MethodQuery, 6},
		{"Mutate", abi.MethodMutate, 7},
		{"Capabilities", abi.MethodCapabilities, 8},
		{"ID", abi.MethodID, 9},
		{"Version", abi.MethodVersion, 10},
		{"Stream", abi.MethodStream, 11},
		{"Transaction", abi.MethodTransaction, 12},
		{"Subscribe", abi.MethodSubscribe, 13},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := uint8(tc.method); got != tc.wantID {
				t.Errorf("Method%s: want ID %d, got %d", tc.name, tc.wantID, got)
			}
		})
	}
}

func TestMethodNameRoundTrip(t *testing.T) {
	t.Parallel()
	methods := []abi.Method{
		abi.MethodConnect,
		abi.MethodPing,
		abi.MethodHealthCheck,
		abi.MethodClose,
		abi.MethodIntrospect,
		abi.MethodQuery,
		abi.MethodMutate,
		abi.MethodCapabilities,
		abi.MethodID,
		abi.MethodVersion,
		abi.MethodStream,
		abi.MethodTransaction,
		abi.MethodSubscribe,
	}
	for _, m := range methods {
		m := m
		t.Run(m.String(), func(t *testing.T) {
			t.Parallel()
			parsed, err := abi.ParseMethod(m.String())
			if err != nil {
				t.Fatalf("ParseMethod(%q): unexpected error: %v", m.String(), err)
			}
			if parsed != m {
				t.Errorf("round-trip failed: want %v, got %v", m, parsed)
			}
		})
	}

	_, err := abi.ParseMethod("NotAMethod")
	if !errors.Is(err, abi.ErrUnknownMethod) {
		t.Errorf("ParseMethod(unknown): want ErrUnknownMethod, got %v", err)
	}
}

func TestMethodIDOutOfRange(t *testing.T) {
	t.Parallel()
	cases := []abi.Method{
		abi.Method(0),
		abi.Method(14),  // reserved but currently invalid
		abi.Method(127), // reserved but currently invalid
		abi.Method(128),
		abi.Method(255), // max uint8
	}
	for _, m := range cases {
		m := m
		t.Run(m.String(), func(t *testing.T) {
			t.Parallel()
			if m.Valid() {
				t.Errorf("Method(%d).Valid() want false, got true", uint8(m))
			}
		})
	}

	unknowns := []string{"", "Method0", "Method128", "Method999"}
	for _, name := range unknowns {
		_, err := abi.ParseMethod(name)
		if !errors.Is(err, abi.ErrUnknownMethod) {
			t.Errorf("ParseMethod(%q): want ErrUnknownMethod, got %v", name, err)
		}
	}
}
