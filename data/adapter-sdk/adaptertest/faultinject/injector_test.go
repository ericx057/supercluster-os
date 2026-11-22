package faultinject_test

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

func TestPublicActionsMatchPrivate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		public  faultinject.Action
		private private.Action
	}{
		{"ActionUnspecified", faultinject.ActionUnspecified, private.ActionUnspecified},
		{"ActionPass", faultinject.ActionPass, private.ActionPass},
		{"ActionError", faultinject.ActionError, private.ActionError},
		{"ActionPanic", faultinject.ActionPanic, private.ActionPanic},
		{"ActionDelay", faultinject.ActionDelay, private.ActionDelay},
		{"ActionCancel", faultinject.ActionCancel, private.ActionCancel},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.public != tc.private {
				t.Errorf("public %s = %d, private = %d; must be equal",
					tc.name, tc.public, tc.private)
			}
		})
	}
}

func TestParseActionRoundTrip(t *testing.T) {
	t.Parallel()

	canonical := []string{"pass", "error", "panic", "delay", "cancel"}
	for _, name := range canonical {
		name := name
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := faultinject.ParseAction(name)
			if err != nil {
				t.Fatalf("ParseAction(%q) error = %v, want nil", name, err)
			}
			if got.String() != name {
				t.Errorf("ParseAction(%q).String() = %q, want %q", name, got.String(), name)
			}
		})
	}
}

func TestParseActionInvalid(t *testing.T) {
	t.Parallel()

	_, err := faultinject.ParseAction("bogus-action")
	if err == nil {
		t.Fatal("ParseAction(bogus) = nil error, want ErrInvalidAction")
	}
	if !errors.Is(err, faultinject.ErrInvalidAction) {
		t.Errorf("errors.Is(err, ErrInvalidAction) = false, want true; err = %v", err)
	}
}
