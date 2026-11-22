package dynamodb

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

const capacityWindowSeconds = 1.0

const capacityThresholdRatio = 0.70

const capacityDebounceWindow = 60 * time.Second

// Dashboards match on this message; keep it stable.
const capacityPressureMessage = "dynamodb_capacity_pressure"

const (
	capacityKindRCU = "rcu"
	capacityKindWCU = "wcu"
)

type CapacityTracker struct {
	obs base.Observer
	now func() time.Time

	mu sync.Mutex

	mode CapacityMode

	allocRCU map[string]int64
	allocWCU map[string]int64

	ewmaRCU map[string]*ewmaState
	ewmaWCU map[string]*ewmaState

	lastEmit map[string]time.Time
}

type ewmaState struct {
	value    float64
	lastSeen time.Time
}

func NewCapacityTracker(obs base.Observer, now func() time.Time) *CapacityTracker {
	if now == nil {
		now = time.Now
	}
	return &CapacityTracker{
		obs:      obs,
		now:      now,
		allocRCU: map[string]int64{},
		allocWCU: map[string]int64{},
		ewmaRCU:  map[string]*ewmaState{},
		ewmaWCU:  map[string]*ewmaState{},
		lastEmit: map[string]time.Time{},
	}
}

func (c *CapacityTracker) Configure(cfg DynamoConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mode = cfg.CapacityMode

	// Replaced, not merged: a table whose allocation was removed must stop emitting.
	c.allocRCU = make(map[string]int64, len(cfg.ProvisionedRCU))
	for k, v := range cfg.ProvisionedRCU {
		c.allocRCU[k] = v
	}
	c.allocWCU = make(map[string]int64, len(cfg.ProvisionedWCU))
	for k, v := range cfg.ProvisionedWCU {
		c.allocWCU[k] = v
	}
}

// A nil cc is a no-op.
func (c *CapacityTracker) Report(ctx context.Context, cc *ConsumedCapacity) {
	if cc == nil || cc.TableName == "" {
		return
	}

	rcu, wcu := splitConsumed(cc)

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()

	// Fold even when emission is gated, so a later switch to provisioned has history.
	if rcu > 0 {
		c.foldLocked(c.ewmaRCU, cc.TableName, rcu, now)
	}
	if wcu > 0 {
		c.foldLocked(c.ewmaWCU, cc.TableName, wcu, now)
	}

	if c.mode != CapacityProvisioned {
		return
	}

	if rcu > 0 {
		c.maybeEmitLocked(ctx, cc.TableName, capacityKindRCU, c.ewmaRCU[cc.TableName], c.allocRCU[cc.TableName], now)
	}
	if wcu > 0 {
		c.maybeEmitLocked(ctx, cc.TableName, capacityKindWCU, c.ewmaWCU[cc.TableName], c.allocWCU[cc.TableName], now)
	}
}

// value' = value*(window-dt)/window + sample, dt clamped to [0, window]:
// a rolling 1s rate without a per-sample buffer.
func (c *CapacityTracker) foldLocked(states map[string]*ewmaState, table string, sample float64, now time.Time) {
	st, ok := states[table]
	if !ok {
		states[table] = &ewmaState{value: sample, lastSeen: now}
		return
	}
	dt := now.Sub(st.lastSeen).Seconds()
	if dt < 0 {
		// Clock skew: never let a negative dt amplify the value.
		dt = 0
	}
	if dt > capacityWindowSeconds {
		dt = capacityWindowSeconds
	}
	decay := (capacityWindowSeconds - dt) / capacityWindowSeconds
	st.value = st.value*decay + sample
	st.lastSeen = now
}

func (c *CapacityTracker) maybeEmitLocked(ctx context.Context, table, kind string, st *ewmaState, allocated int64, now time.Time) {
	if st == nil {
		return
	}
	if allocated <= 0 {
		return
	}
	ratio := st.value / float64(allocated)
	if ratio <= capacityThresholdRatio {
		return
	}

	debounceKey := table + "|" + kind
	if last, ok := c.lastEmit[debounceKey]; ok {
		if now.Sub(last) < capacityDebounceWindow {
			return
		}
	}
	c.lastEmit[debounceKey] = now

	attrs := map[string]string{
		"table":               table,
		"kind":                kind,
		"ratio":               strconv.FormatFloat(ratio, 'f', 3, 64),
		allocAttrKey(kind):    strconv.FormatInt(allocated, 10),
		consumedAttrKey(kind): strconv.FormatFloat(st.value, 'f', 3, 64),
	}
	c.obs.Log(ctx, base.LogLevelWarn, capacityPressureMessage, attrs)
}

// An unsplit CapacityUnits total is attributed to the read axis.
func splitConsumed(cc *ConsumedCapacity) (rcu, wcu float64) {
	rcu = cc.ReadCapacityUnits
	wcu = cc.WriteCapacityUnits
	if rcu == 0 && wcu == 0 && cc.CapacityUnits > 0 {
		rcu = cc.CapacityUnits
	}
	return rcu, wcu
}

func allocAttrKey(kind string) string {
	if kind == capacityKindWCU {
		return "allocated_wcu"
	}
	return "allocated_rcu"
}

func consumedAttrKey(kind string) string {
	if kind == capacityKindWCU {
		return "consumed_wcu"
	}
	return "consumed_rcu"
}
