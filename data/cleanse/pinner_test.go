package cleanse

import (
	"sync"
	"testing"
)

func TestPinnerPinUnpin(t *testing.T) {
	p := NewPinner()
	if p.InFlight("t", "r", 1) != 0 {
		t.Fatal("fresh pinner must report 0")
	}
	unpin := p.Pin("t", "r", 1)
	if p.InFlight("t", "r", 1) != 1 {
		t.Errorf("after pin = %d, want 1", p.InFlight("t", "r", 1))
	}
	unpin()
	unpin()
	if p.InFlight("t", "r", 1) != 0 {
		t.Errorf("after unpin = %d, want 0", p.InFlight("t", "r", 1))
	}
}

func TestPinnerConcurrent(t *testing.T) {
	p := NewPinner()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unpin := p.Pin("t", "r", 1)
			unpin()
		}()
	}
	wg.Wait()
	if p.InFlight("t", "r", 1) != 0 {
		t.Errorf("after balanced pin/unpin = %d, want 0", p.InFlight("t", "r", 1))
	}
}
