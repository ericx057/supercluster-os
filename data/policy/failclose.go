package policy

import (
	"sync"
	"time"
)

const FailCloseGrace = 60 * time.Second

const (
	poolActionEject   = "eject"
	poolActionRecover = "recover"
)

// LBPoolHook gets ("eject", latest, since) going unhealthy and ("recover", local, 0)
// going healthy. It must not block.
type LBPoolHook func(action string, sha [32]byte, since time.Duration)

// FailCloseGate is safe for concurrent use.
type FailCloseGate struct {
	mu            sync.Mutex
	clock         Clock
	grace         time.Duration
	hook          LBPoolHook
	localSHA      [32]byte
	latestSHA     [32]byte
	localSet      bool
	latestSet     bool
	divergedSince time.Time
	serving       bool
	ejected       bool
	lastReason    string
}

// NewFailCloseGate serves until proven divergent; hook and clock may be nil.
func NewFailCloseGate(clock Clock, hook LBPoolHook) *FailCloseGate {
	if clock == nil {
		clock = wallClock{}
	}
	return &FailCloseGate{
		clock:   clock,
		grace:   FailCloseGrace,
		hook:    hook,
		serving: true,
	}
}

func (g *FailCloseGate) ObserveLocal(sha [32]byte) {
	g.mu.Lock()
	g.localSHA = sha
	g.localSet = true
	emit := g.reconcileLocked()
	g.mu.Unlock()
	if emit != nil {
		emit()
	}
}

func (g *FailCloseGate) ObserveLatest(sha [32]byte) {
	g.mu.Lock()
	g.latestSHA = sha
	g.latestSet = true
	emit := g.reconcileLocked()
	g.mu.Unlock()
	if emit != nil {
		emit()
	}
}

func (g *FailCloseGate) ShouldServe() bool {
	g.mu.Lock()
	emit := g.reconcileLocked()
	serving := g.serving
	g.mu.Unlock()
	if emit != nil {
		emit()
	}
	return serving
}

func (g *FailCloseGate) Reason() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.serving {
		return ""
	}
	return g.lastReason
}

func (g *FailCloseGate) reconcileLocked() func() {
	if !g.localSet || !g.latestSet {
		return nil
	}
	now := g.clock.Now()
	if g.localSHA == g.latestSHA {
		g.divergedSince = time.Time{}
		if g.ejected {
			g.ejected = false
			g.serving = true
			g.lastReason = ""
			if g.hook != nil {
				hook := g.hook
				sha := g.localSHA
				return func() { hook(poolActionRecover, sha, 0) }
			}
		} else {
			g.serving = true
			g.lastReason = ""
		}
		return nil
	}

	if g.divergedSince.IsZero() {
		g.divergedSince = now
	}
	elapsed := now.Sub(g.divergedSince)
	if elapsed > g.grace {
		if !g.ejected {
			g.ejected = true
			g.serving = false
			g.lastReason = "SHA mismatch: local and latest diverged for more than 60s"
			if g.hook != nil {
				hook := g.hook
				sha := g.latestSHA
				return func() { hook(poolActionEject, sha, elapsed) }
			}
		}
		return nil
	}
	g.serving = true
	g.lastReason = ""
	return nil
}
