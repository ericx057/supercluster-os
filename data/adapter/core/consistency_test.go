package core_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestConsistencyModelStringRoundTrip(t *testing.T) {
	t.Parallel()
	for _, c := range core.AllConsistencyModels() {
		s := c.String()
		got, err := core.ParseConsistency(s)
		if err != nil {
			t.Errorf("ParseConsistency(%q) error: %v", s, err)
			continue
		}
		if got != c {
			t.Errorf("ParseConsistency(%q) = %v; want %v", s, got, c)
		}
	}
}

func TestConsistencyModelParseRejectsUnknown(t *testing.T) {
	t.Parallel()
	if _, err := core.ParseConsistency("definitely-not-a-real-model"); err == nil {
		t.Errorf("ParseConsistency(unknown) = nil error; want error")
	}
}

func TestConsistencyModelEnumCoversCanonicalSet(t *testing.T) {
	t.Parallel()
	required := []core.ConsistencyModel{
		core.ConsistencyStrong,
		core.ConsistencyBoundedStaleness,
		core.ConsistencyEventual,
		core.ConsistencySnapshot,
		core.ConsistencyLinearizable,
		core.ConsistencyReadCommitted,
		core.ConsistencyRepeatableRead,
		core.ConsistencyReadAfterWrite,
	}
	seen := map[core.ConsistencyModel]bool{}
	for _, c := range core.AllConsistencyModels() {
		seen[c] = true
	}
	for _, want := range required {
		if !seen[want] {
			t.Errorf("AllConsistencyModels missing %s", want)
		}
	}
}

func TestConsistencyModelZeroValueIsUnspecified(t *testing.T) {
	t.Parallel()
	var zero core.ConsistencyModel
	if zero != core.ConsistencyUnspecified {
		t.Errorf("zero ConsistencyModel = %s; want Unspecified", zero)
	}
}
