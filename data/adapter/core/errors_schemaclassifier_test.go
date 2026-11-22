package core_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrorCode_SchemaClassifierIntegerValuesAreStable(t *testing.T) {
	t.Parallel()
	if int(core.SCHEMA_DRIFT_BLOCKED) != 33 {
		t.Errorf("SCHEMA_DRIFT_BLOCKED = %d; want 33", int(core.SCHEMA_DRIFT_BLOCKED))
	}
	if int(core.SCHEMA_QUARANTINED) != 34 {
		t.Errorf("SCHEMA_QUARANTINED = %d; want 34", int(core.SCHEMA_QUARANTINED))
	}
	if int(core.CLASSIFIER_DISABLED) != 35 {
		t.Errorf("CLASSIFIER_DISABLED = %d; want 35", int(core.CLASSIFIER_DISABLED))
	}
	if int(core.CLASSIFIER_TIMEOUT) != 36 {
		t.Errorf("CLASSIFIER_TIMEOUT = %d; want 36", int(core.CLASSIFIER_TIMEOUT))
	}
}

func TestErrorCode_SchemaClassifierStringNamesAreWireStable(t *testing.T) {
	t.Parallel()
	cases := map[core.ErrorCode]string{
		core.SCHEMA_DRIFT_BLOCKED: "SCHEMA_DRIFT_BLOCKED",
		core.SCHEMA_QUARANTINED:   "SCHEMA_QUARANTINED",
		core.CLASSIFIER_DISABLED:  "CLASSIFIER_DISABLED",
		core.CLASSIFIER_TIMEOUT:   "CLASSIFIER_TIMEOUT",
	}
	for code, want := range cases {
		if got := code.String(); got != want {
			t.Errorf("ErrorCode(%d).String() = %q; want %q", int(code), got, want)
		}
	}
}

func TestErrorCode_SchemaClassifierCodesAreDistinct(t *testing.T) {
	t.Parallel()
	seen := map[string]int{}
	for i := 0; i <= 36; i++ {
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
	wantPresent := []string{
		"SCHEMA_DRIFT_BLOCKED", "SCHEMA_QUARANTINED",
		"CLASSIFIER_DISABLED", "CLASSIFIER_TIMEOUT",
	}
	for _, name := range wantPresent {
		if _, ok := seen[name]; !ok {
			t.Errorf("ErrorCode %s not reachable in 0..36 walk", name)
		}
	}
}

func TestErrorCode_SchemaClassifierAppearInAllErrorCodes(t *testing.T) {
	t.Parallel()
	all := core.AllErrorCodes()
	want := map[core.ErrorCode]bool{
		core.SCHEMA_DRIFT_BLOCKED: false,
		core.SCHEMA_QUARANTINED:   false,
		core.CLASSIFIER_DISABLED:  false,
		core.CLASSIFIER_TIMEOUT:   false,
	}
	for _, c := range all {
		if _, ok := want[c]; ok {
			want[c] = true
		}
	}
	for c, present := range want {
		if !present {
			t.Errorf("ErrorCode %s missing from AllErrorCodes()", c)
		}
	}
}

func TestErrorCode_SchemaClassifierNotRetryable(t *testing.T) {
	t.Parallel()
	codes := []core.ErrorCode{
		core.SCHEMA_DRIFT_BLOCKED,
		core.SCHEMA_QUARANTINED,
		core.CLASSIFIER_DISABLED,
		core.CLASSIFIER_TIMEOUT,
	}
	for _, c := range codes {
		if c.Retryable() {
			t.Errorf("%s should NOT be retryable", c)
		}
	}
}
