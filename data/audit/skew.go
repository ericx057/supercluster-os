package audit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const DefaultSkewThreshold = 100 * time.Millisecond

type Clock interface{ Now() time.Time }

type Reference interface {
	Now(ctx context.Context) (time.Time, error)
}

type SkewEventKind uint8

const (
	skewKindZero  SkewEventKind = 0 //nolint:deadcode,unused
	SkewDetected  SkewEventKind = 1
	SkewRecovered SkewEventKind = 2
	SkewRefError  SkewEventKind = 3
)

func (k SkewEventKind) String() string {
	switch k {
	case SkewDetected:
		return "TIME_SKEW_DETECTED"
	case SkewRecovered:
		return "TIME_SKEW_RECOVERED"
	case SkewRefError:
		return "TIME_SKEW_REFERENCE_ERROR"
	}
	return fmt.Sprintf("TIME_SKEW_UNKNOWN_%d", k)
}

type SkewEvent struct {
	Kind       SkewEventKind
	AbsSkew    time.Duration
	Threshold  time.Duration
	ObservedAt time.Time
	RefError   string
}

type SkewListener func(SkewEvent)

type LBRemoval func(removed bool)

type SkewGate struct {
	local     Clock
	ref       Reference
	threshold time.Duration

	mu          sync.Mutex
	healthy     bool
	skewSamples uint64
	listener    SkewListener
	lbRemoval   LBRemoval
}

type SkewOption func(*SkewGate)

func WithSkewListener(fn SkewListener) SkewOption {
	return func(g *SkewGate) { g.listener = fn }
}

func WithLBRemoval(fn LBRemoval) SkewOption {
	return func(g *SkewGate) { g.lbRemoval = fn }
}

func NewSkewGate(local Clock, ref Reference, threshold time.Duration, opts ...SkewOption) *SkewGate {
	if local == nil || ref == nil || threshold <= 0 {
		return nil
	}
	g := &SkewGate{
		local:     local,
		ref:       ref,
		threshold: threshold,
		healthy:   true,
	}
	for _, opt := range opts {
		opt(g)
	}
	return g
}

func (g *SkewGate) Sample(ctx context.Context) error {
	refNow, err := g.ref.Now(ctx)
	if err != nil {
		g.mu.Lock()
		listener := g.listener
		g.mu.Unlock()
		if listener != nil {
			listener(SkewEvent{
				Kind:       SkewRefError,
				Threshold:  g.threshold,
				ObservedAt: g.local.Now(),
				RefError:   err.Error(),
			})
		}
		return core.Wrap(core.INTERNAL_ERROR, err,
			core.Field{Key: "skew_reference_error"})
	}

	localNow := g.local.Now()
	absSkew := refNow.Sub(localNow)
	if absSkew < 0 {
		absSkew = -absSkew
	}

	g.mu.Lock()
	wasHealthy := g.healthy
	nowHealthy := absSkew <= g.threshold
	if !nowHealthy {
		g.skewSamples++
	}
	g.healthy = nowHealthy
	listener := g.listener
	lbHook := g.lbRemoval
	g.mu.Unlock()

	if wasHealthy != nowHealthy {
		ev := SkewEvent{
			AbsSkew:    absSkew,
			Threshold:  g.threshold,
			ObservedAt: localNow,
		}
		if nowHealthy {
			ev.Kind = SkewRecovered
		} else {
			ev.Kind = SkewDetected
		}
		if listener != nil {
			listener(ev)
		}
		if lbHook != nil {
			lbHook(!nowHealthy)
		}
	}

	if !nowHealthy {
		return core.Wrap(core.INTERNAL_ERROR, nil,
			core.Field{Key: "skew_observed_abs"},
			core.Field{Key: "skew_threshold"})
	}
	return nil
}

func (g *SkewGate) Healthy() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.healthy
}

func (g *SkewGate) SkewSamples() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.skewSamples
}

func (g *SkewGate) CheckAuditWritePermitted() error {
	if g.Healthy() {
		return nil
	}
	return core.Wrap(core.INTERNAL_ERROR, nil,
		core.Field{Key: "skew_threshold"})
}

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }
