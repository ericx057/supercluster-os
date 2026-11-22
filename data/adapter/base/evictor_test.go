package base_test

import (
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type fakeEvictor struct {
	mu      sync.Mutex
	evicted []string
}

func (f *fakeEvictor) Evict(connectionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.evicted = append(f.evicted, connectionID)
}

func (f *fakeEvictor) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.evicted))
	copy(out, f.evicted)
	return out
}

func TestPoisonDetector_InvokesEvictorOnTrip(t *testing.T) {
	t.Parallel()
	ev := &fakeEvictor{}
	d := base.NewPoisonDetector(3, base.WithEvictor(ev))
	for i := 0; i < 3; i++ {
		d.Record("conn-A", base.ErrorClassConnection)
	}
	got := ev.snapshot()
	if len(got) != 1 || got[0] != "conn-A" {
		t.Errorf("Evicted = %v, want [conn-A]", got)
	}
	d.Record("conn-A", base.ErrorClassConnection)
	if got2 := ev.snapshot(); len(got2) != 1 {
		t.Errorf("Evictor fired again on already-poisoned: %v", got2)
	}
}

func TestEvictor_DefaultsToNoop(t *testing.T) {
	t.Parallel()
	d := base.NewPoisonDetector(3)
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("default detector panicked on trip: %v", r)
		}
	}()
	for i := 0; i < 3; i++ {
		d.Record("conn-A", base.ErrorClassConnection)
	}
	if !d.IsPoisoned("conn-A") {
		t.Errorf("default-evictor path did not flag the connection")
	}
}

func TestPoisonDetector_EvictorOnlyFiresForPoisoningClasses(t *testing.T) {
	t.Parallel()
	ev := &fakeEvictor{}
	d := base.NewPoisonDetector(3, base.WithEvictor(ev))
	for i := 0; i < 3; i++ {
		d.Record("conn-A", base.ErrorClassTransient)
	}
	if got := ev.snapshot(); len(got) != 0 {
		t.Errorf("Evictor fired on transient streak: %v", got)
	}
}
