package core_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrorCode_ResidencyIntegerValueIsStable(t *testing.T) {
	t.Parallel()
	if int(core.RESIDENCY_VIOLATION) != 37 {
		t.Errorf("RESIDENCY_VIOLATION = %d; want 37", int(core.RESIDENCY_VIOLATION))
	}
}

func TestErrorCode_ResidencyStringNameIsWireStable(t *testing.T) {
	t.Parallel()
	if got, want := core.RESIDENCY_VIOLATION.String(), "RESIDENCY_VIOLATION"; got != want {
		t.Errorf("RESIDENCY_VIOLATION.String() = %q; want %q", got, want)
	}
}

func TestErrorCode_ResidencyDistinctThrough37(t *testing.T) {
	t.Parallel()
	seen := map[string]int{}
	for i := 0; i <= 37; i++ {
		c := core.ErrorCode(i)
		name := c.String()
		if name == "UNKNOWN" {
			continue
		}
		if prev, ok := seen[name]; ok {
			t.Errorf("ErrorCode collision: %d and %d both map to %q", prev, i, name)
		}
		seen[name] = i
	}
	if _, ok := seen["RESIDENCY_VIOLATION"]; !ok {
		t.Errorf("RESIDENCY_VIOLATION not reachable in 0..37 walk")
	}
}

func TestErrorCode_ResidencyAppearInAllErrorCodes(t *testing.T) {
	t.Parallel()
	all := core.AllErrorCodes()
	for _, c := range all {
		if c == core.RESIDENCY_VIOLATION {
			return
		}
	}
	t.Errorf("RESIDENCY_VIOLATION missing from AllErrorCodes()")
}

func TestErrorCode_ResidencyNotRetryable(t *testing.T) {
	t.Parallel()
	if core.RESIDENCY_VIOLATION.Retryable() {
		t.Errorf("RESIDENCY_VIOLATION must not be retryable")
	}
}
