package core_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var cleaningCodes = []struct {
	code core.ErrorCode
	want int
	name string
}{
	{core.QUALITY_THRESHOLD_FAILED, 38, "QUALITY_THRESHOLD_FAILED"},
	{core.CLEANSE_RULE_INVALID, 39, "CLEANSE_RULE_INVALID"},
	{core.CLEAN_JOB_HALTED, 40, "CLEAN_JOB_HALTED"},
	{core.CLEAN_JOB_STUCK, 41, "CLEAN_JOB_STUCK"},
	{core.CLEAN_CANARY_FAILED, 42, "CLEAN_CANARY_FAILED"},
	{core.CLEAN_RECONCILE_FAILED, 43, "CLEAN_RECONCILE_FAILED"},
	{core.CLEAN_ROLLBACK_FAILED, 44, "CLEAN_ROLLBACK_FAILED"},
}

func TestErrorCode_CleaningIntegerValuesAreStable(t *testing.T) {
	t.Parallel()
	for _, c := range cleaningCodes {
		if int(c.code) != c.want {
			t.Errorf("%s = %d; want %d", c.name, int(c.code), c.want)
		}
	}
}

func TestErrorCode_CleaningStringNamesAreWireStable(t *testing.T) {
	t.Parallel()
	for _, c := range cleaningCodes {
		if got := c.code.String(); got != c.name {
			t.Errorf("ErrorCode(%d).String() = %q; want %q", int(c.code), got, c.name)
		}
	}
}

func TestErrorCode_CleaningDistinctThrough44(t *testing.T) {
	t.Parallel()
	seen := map[string]int{}
	for i := 0; i <= 44; i++ {
		name := core.ErrorCode(i).String()
		if name == "UNKNOWN" {
			continue
		}
		if prev, ok := seen[name]; ok {
			t.Errorf("ErrorCode collision: %d and %d both map to %q", prev, i, name)
		}
		seen[name] = i
	}
	for _, c := range cleaningCodes {
		if _, ok := seen[c.name]; !ok {
			t.Errorf("%s not reachable in 0..44 walk", c.name)
		}
	}
}

func TestErrorCode_CleaningAppearInAllErrorCodes(t *testing.T) {
	t.Parallel()
	all := core.AllErrorCodes()
	inAll := make(map[core.ErrorCode]bool, len(all))
	for _, c := range all {
		inAll[c] = true
	}
	for _, c := range cleaningCodes {
		if !inAll[c.code] {
			t.Errorf("%s missing from AllErrorCodes()", c.name)
		}
	}
}

func TestErrorCode_CleaningNotRetryable(t *testing.T) {
	t.Parallel()
	for _, c := range cleaningCodes {
		if c.code.Retryable() {
			t.Errorf("%s must not be retryable", c.name)
		}
	}
}
