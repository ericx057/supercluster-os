package base_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func TestPoison_DetectsConsecutiveSameClassFailures(t *testing.T) {
	t.Parallel()
	d := base.NewPoisonDetector(3)
	for i := 0; i < 3; i++ {
		d.Record("conn-A", base.ErrorClassConnection)
	}
	if !d.IsPoisoned("conn-A") {
		t.Errorf("conn-A not flagged as poisoned after 3 connection-class failures")
	}
}

func TestPoison_DifferentClassesDoNotPoison(t *testing.T) {
	t.Parallel()
	d := base.NewPoisonDetector(3)
	d.Record("conn-A", base.ErrorClassConnection)
	d.Record("conn-A", base.ErrorClassPermission)
	d.Record("conn-A", base.ErrorClassConnection)
	d.Record("conn-A", base.ErrorClassPermission)
	if d.IsPoisoned("conn-A") {
		t.Errorf("conn-A erroneously poisoned by alternating classes")
	}
}

func TestPoison_SuccessResetsCounter(t *testing.T) {
	t.Parallel()
	d := base.NewPoisonDetector(3)
	d.Record("conn-A", base.ErrorClassConnection)
	d.Record("conn-A", base.ErrorClassConnection)
	d.RecordSuccess("conn-A")
	d.Record("conn-A", base.ErrorClassConnection)
	if d.IsPoisoned("conn-A") {
		t.Errorf("conn-A poisoned after a success reset")
	}
}

func TestPoison_PerConnectionIsolation(t *testing.T) {
	t.Parallel()
	d := base.NewPoisonDetector(3)
	for i := 0; i < 3; i++ {
		d.Record("conn-A", base.ErrorClassConnection)
	}
	d.Record("conn-B", base.ErrorClassConnection)
	if !d.IsPoisoned("conn-A") {
		t.Errorf("conn-A should be poisoned")
	}
	if d.IsPoisoned("conn-B") {
		t.Errorf("conn-B should NOT be poisoned (only 1 failure)")
	}
}

func TestPoison_PoisonedListReflectsAllPoisoned(t *testing.T) {
	t.Parallel()
	d := base.NewPoisonDetector(2)
	for i := 0; i < 2; i++ {
		d.Record("conn-A", base.ErrorClassConnection)
		d.Record("conn-B", base.ErrorClassConnection)
	}
	got := d.Poisoned()
	if len(got) != 2 {
		t.Fatalf("Poisoned() = %v, want 2 entries", got)
	}
	have := map[string]bool{got[0]: true, got[1]: true}
	if !have["conn-A"] || !have["conn-B"] {
		t.Errorf("Poisoned() = %v, want [conn-A conn-B] in any order", got)
	}
}
