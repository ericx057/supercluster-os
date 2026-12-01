// Package admission meters agents, swarms and backends against finite per-minute
// ceilings before any backend is touched.
package admission

import (
	"errors"
	"sort"
	"sync"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

// Limits are the fail-safe defaults; every field must be > 0, so there is no way
// to spell "unlimited".
type Limits struct {
	DefaultAgentRPM   int   // per-agent requests/min when the token declares none
	DefaultAgentCost  int64 // per-agent cost units when the token declares none
	SwarmRPM          int   // aggregate requests/min per (tenant, cohort); see Cohort
	DefaultBackendRPM int   // per-source calls/min when the connector declares no ceiling
	// CostTTL MUST be >= the maximum agent-token lifetime, or sweeping an idle
	// entry resets that agent's budget.
	CostTTL time.Duration
	// ReplicaShare divides every ceiling as floor(x / ReplicaShare), so the sum
	// across replicas never exceeds the declared ceiling.
	ReplicaShare int
}

// Share returns 0 when the ceiling cannot split that wide; callers must deny.
func Share[T ~int | ~int64](total T, replicas int) T {
	if replicas <= 1 {
		return total
	}
	return total / T(replicas)
}

// window is a two-bucket sliding-window counter: the previous minute's count is
// linearly discounted as the current minute progresses.
type window struct {
	start time.Time // truncated to the minute
	cur   int
	prev  int
}

const (
	// windowRetention is the age past which a window holds neither bucket.
	windowRetention      = 2 * time.Minute
	sweepEveryAdmissions = 4096
)

type costEntry struct {
	units int64
	last  time.Time
}

// Controller is safe for concurrent use.
type Controller struct {
	mu        sync.Mutex
	limits    Limits
	now       func() time.Time
	windows   map[string]*window
	costs     map[string]*costEntry
	denials   map[string]int64
	sweeps    int
	lastSweep time.Time
}

func NewController(l Limits, now func() time.Time) (*Controller, error) {
	if l.DefaultAgentRPM <= 0 || l.DefaultAgentCost <= 0 || l.SwarmRPM <= 0 ||
		l.DefaultBackendRPM <= 0 || l.CostTTL <= 0 || l.ReplicaShare < 1 || now == nil {
		return nil, errors.New("admission: every limit must be > 0 and a clock is required")
	}
	return &Controller{limits: l, now: now, lastSweep: now(), windows: map[string]*window{},
		costs: map[string]*costEntry{}, denials: map[string]int64{}}, nil
}

// deny must be called with c.mu held.
func (c *Controller) deny(reason string) error {
	c.denials[reason]++
	return core.New(core.RATE_LIMITED, reason)
}

type Stats struct {
	Denials     map[string]int64
	Windows     int
	CostEntries int
}

func (c *Controller) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := make(map[string]int64, len(c.denials))
	for k, v := range c.denials {
		d[k] = v
	}
	return Stats{Denials: d, Windows: len(c.windows), CostEntries: len(c.costs)}
}

// AgentCost.Key is the ledger key, never spend detail, so it is safe to expose.
type AgentCost struct {
	Key   string `json:"key"`
	Units int64  `json:"units"`
}

func (c *Controller) TopCostAgents(n int) []AgentCost {
	if n <= 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]AgentCost, 0, len(c.costs))
	for k, ce := range c.costs {
		out = append(out, AgentCost{Key: k, Units: ce.units})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Units > out[j].Units })
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// Cohort is the principal's ParentWorkflow, or its AgentID when it has none.
func Cohort(p agent.Principal) string {
	if p.ParentWorkflow != "" {
		return p.ParentWorkflow
	}
	return p.AgentID
}

// AdmitAgent exempts operators. A subagent also draws from every ancestor's
// ledger and windows, so N children share the parent's budget.
func (c *Controller) AdmitAgent(p agent.Principal) error {
	if !p.IsAgent() {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	maxCost := p.Budget.MaxCostUnits
	if maxCost <= 0 {
		maxCost = c.limits.DefaultAgentCost
	}
	rpm := p.Budget.RequestsPerMin
	if rpm <= 0 {
		rpm = c.limits.DefaultAgentRPM
	}
	// A ceiling that floors below 1 per replica denies.
	maxCost = Share(maxCost, c.limits.ReplicaShare)
	rpm = Share(rpm, c.limits.ReplicaShare)
	swarmRPM := Share(c.limits.SwarmRPM, c.limits.ReplicaShare)
	if maxCost < 1 || rpm < 1 || swarmRPM < 1 {
		return c.deny("ceiling_below_replica_share")
	}

	ids := append([]string{p.AgentID}, p.Ancestors()...)
	for _, id := range ids {
		if ce := c.costs["cost/"+p.Tenant+"/"+id]; ce != nil {
			ce.last = c.now()
			if ce.units >= maxCost {
				return c.deny("agent_budget_exhausted")
			}
		}
	}
	now := c.now()
	minStart := now.Truncate(time.Minute)
	c.maybeSweep(minStart)
	agentKeys := make([]string, 0, len(ids))
	for _, id := range ids {
		k := "agent/" + p.Tenant + "/" + id
		if !c.canAllow(k, rpm, now, minStart) {
			return c.deny("agent_rate_exceeded")
		}
		agentKeys = append(agentKeys, k)
	}
	swarmKey := "swarm/" + p.Tenant + "/" + Cohort(p)
	if !c.canAllow(swarmKey, swarmRPM, now, minStart) {
		return c.deny("swarm_rate_exceeded")
	}
	for _, k := range agentKeys {
		c.commitAllow(k, minStart)
	}
	c.commitAllow(swarmKey, minStart)
	return nil
}

// AdmitService meters only a service/ window, so callers behind one shared
// identity never consume each other's agent windows. rpm <= 0 denies; there is no default.
func (c *Controller) AdmitService(tenant, id string, rpm int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	rpm = Share(rpm, c.limits.ReplicaShare)
	if rpm < 1 {
		return c.deny("ceiling_below_replica_share")
	}
	if !c.allow("service/"+tenant+"/"+id, rpm) {
		return c.deny("service_rate_exceeded")
	}
	return nil
}

// AdmitBackend meters per tenant and globally; ceilingPerMin <= 0 uses the
// fail-safe default, never unlimited.
func (c *Controller) AdmitBackend(tenant, source string, ceilingPerMin int) error {
	if ceilingPerMin <= 0 {
		ceilingPerMin = c.limits.DefaultBackendRPM
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ceilingPerMin = Share(ceilingPerMin, c.limits.ReplicaShare)
	if ceilingPerMin < 1 {
		return c.deny("ceiling_below_replica_share")
	}
	now := c.now()
	minStart := now.Truncate(time.Minute)
	c.maybeSweep(minStart)
	tenantKey := "backend/" + tenant + "/" + source
	globalKey := "backend-global/" + source
	if !c.canAllow(tenantKey, ceilingPerMin, now, minStart) {
		return c.deny("backend_rate_exceeded")
	}
	if !c.canAllow(globalKey, ceilingPerMin, now, minStart) {
		return c.deny("backend_rate_exceeded")
	}
	c.commitAllow(tenantKey, minStart)
	c.commitAllow(globalKey, minStart)
	return nil
}

// ChargeCost is checked on the next AdmitAgent, so charging never blocks.
func (c *Controller) ChargeCost(p agent.Principal, units int64) {
	if !p.IsAgent() || units <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, id := range append([]string{p.AgentID}, p.Ancestors()...) {
		key := "cost/" + p.Tenant + "/" + id
		ce := c.costs[key]
		if ce == nil {
			ce = &costEntry{}
			c.costs[key] = ce
		}
		ce.units += units
		ce.last = c.now()
	}
}

func (c *Controller) allow(key string, rpm int) bool {
	now := c.now()
	minStart := now.Truncate(time.Minute)
	c.maybeSweep(minStart)
	if !c.canAllow(key, rpm, now, minStart) {
		return false
	}
	c.commitAllow(key, minStart)
	return true
}

func (c *Controller) canAllow(key string, rpm int, now, minStart time.Time) bool {
	w := c.windows[key]
	if w == nil {
		w = &window{start: minStart}
		c.windows[key] = w
	}
	switch {
	case w.start.Equal(minStart):
	case w.start.Add(time.Minute).Equal(minStart):
		w.prev, w.cur, w.start = w.cur, 0, minStart
	default:
		w.prev, w.cur, w.start = 0, 0, minStart
	}
	elapsedFrac := float64(now.Sub(minStart)) / float64(time.Minute)
	return float64(w.prev)*(1-elapsedFrac)+float64(w.cur) < float64(rpm)
}

func (c *Controller) commitAllow(key string, minStart time.Time) {
	w := c.windows[key]
	if w == nil {
		w = &window{start: minStart}
		c.windows[key] = w
	}
	w.cur++
}

// maybeSweep runs every sweepEveryAdmissions admissions or once CostTTL has elapsed, so expired
// cost entries do not linger through a churn lull.
func (c *Controller) maybeSweep(minStart time.Time) {
	c.sweeps++
	if c.sweeps%sweepEveryAdmissions != 0 && minStart.Sub(c.lastSweep) < c.limits.CostTTL {
		return
	}
	c.lastSweep = minStart
	for k, w := range c.windows {
		if minStart.Sub(w.start) >= windowRetention {
			delete(c.windows, k)
		}
	}
	for k, ce := range c.costs {
		if minStart.Sub(ce.last) >= c.limits.CostTTL {
			delete(c.costs, k)
		}
	}
}
