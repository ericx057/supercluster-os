package faultinject_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/adaptertest/faultinject"
	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

func TestPublicSeamPointsMatchPrivate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		public  faultinject.SeamPoint
		private private.SeamPoint
	}{
		{"SeamUnspecified", faultinject.SeamUnspecified, private.SeamUnspecified},
		{"SeamConnect", faultinject.SeamConnect, private.SeamConnect},
		{"SeamQueryStart", faultinject.SeamQueryStart, private.SeamQueryStart},
		{"SeamQueryMid", faultinject.SeamQueryMid, private.SeamQueryMid},
		{"SeamQueryEnd", faultinject.SeamQueryEnd, private.SeamQueryEnd},
		{"SeamCancellation", faultinject.SeamCancellation, private.SeamCancellation},
		{"SeamClose", faultinject.SeamClose, private.SeamClose},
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

func TestParseSeamPointRoundTrip(t *testing.T) {
	t.Parallel()

	canonical := []string{
		"connect", "query-start", "query-mid",
		"query-end", "cancellation", "close",
	}
	for _, name := range canonical {
		name := name
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := faultinject.ParseSeamPoint(name)
			if err != nil {
				t.Fatalf("ParseSeamPoint(%q) error = %v, want nil", name, err)
			}
			if got.String() != name {
				t.Errorf("ParseSeamPoint(%q).String() = %q, want %q", name, got.String(), name)
			}
		})
	}
}

func TestParseSeamPointInvalid(t *testing.T) {
	t.Parallel()

	_, err := faultinject.ParseSeamPoint("bogus-seam")
	if err == nil {
		t.Fatal("ParseSeamPoint(bogus) = nil error, want ErrInvalidSeam")
	}
	if !isInvalidSeam(err) {
		t.Errorf("errors.Is(err, ErrInvalidSeam) = false, want true; err = %v", err)
	}
}

func isInvalidSeam(err error) bool {
	target := faultinject.ErrInvalidSeam
	for err != nil {
		if err == target {
			return true
		}
		type unwrapper interface{ Unwrap() error }
		if u, ok := err.(unwrapper); ok {
			err = u.Unwrap()
		} else {
			break
		}
	}
	return false
}
