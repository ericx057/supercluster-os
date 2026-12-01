package federation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

// roleRefused is the cache-key role for a caller the RoleResolver
// refuses. The leading NUL cannot appear in a policy role, so it collides
// with nothing publishable.
const roleRefused = "\x00refused"

// pinnableCallerAttr is the only caller attribute a cache key can pin.
const pinnableCallerAttr = "agent_id"

type cacheKeyInput struct {
	Tenant   string            `json:"tenant"`
	ScopeAll bool              `json:"scope_all"`
	Scope    []string          `json:"scope"`
	Targets  []Target          `json:"targets"`
	Links    []string          `json:"links"`
	Limit    int               `json:"limit"`
	Policy   string            `json:"policy_epoch"`
	Sync     map[string]string `json:"sync"`
	// Reader narrows an entry to one principal. Empty for ordinary reads, which
	// same-scope agents share; set only for parcel reads.
	Reader string `json:"reader,omitempty"`
	// Role separates agents with equal scope governed by different rules.
	Role string `json:"role,omitempty"`
	// Caller pins the row_filter-bound caller attributes named by
	// Policy.ResultCacheScope; one role can return different rows per agent.
	Caller map[string]string `json:"caller,omitempty"`
	// Residency is keyed because a cache hit never reaches the per-leg residency
	// check, so a revoked region would otherwise stay servable until TTL.
	Residency string `json:"residency_epoch,omitempty"`
	// Aggregate separates an avg entry from a max entry; nil keeps row-read key bytes unchanged.
	Aggregate *AggregateSpec `json:"aggregate,omitempty"`
}

// policyEpoch changes on any bundle activation, so every cached entry for the
// tenant misses.
func policyEpoch(svc *policy.Service, tenant string) string {
	if svc == nil {
		return "unwired"
	}
	var keys []string
	for _, b := range svc.ListActiveBundles(tenant) {
		if b == nil {
			continue
		}
		keys = append(keys, b.Role+"|"+b.Version+"|"+hex.EncodeToString(b.SHA[:]))
	}
	sort.Strings(keys)
	sum := sha256.Sum256([]byte(strings.Join(keys, "\n")))
	return hex.EncodeToString(sum[:])
}

func residencyEpoch(src ResidencyEpoch, tenant string) string {
	if src == nil {
		return ""
	}
	return src.ResidencyEpoch(tenant)
}

// errUncacheable: policy governs this read over inputs no request-shaped key can
// carry.
var errUncacheable = errors.New("federation: tenant policy is not result-cacheable")

func resultCacheScope(svc *policy.Service, tenant string) policy.ResultCacheScope {
	out := policy.ResultCacheScope{Cacheable: true}
	if svc == nil {
		return out
	}
	pins := map[string]bool{}
	for _, b := range svc.ListActiveBundles(tenant) {
		if b == nil {
			continue
		}
		s := b.Policy.ResultCacheScope()
		if !s.Cacheable {
			out.Cacheable = false
		}
		for _, a := range s.PinCallerAttrs {
			pins[a] = true
		}
	}
	for a := range pins {
		out.PinCallerAttrs = append(out.PinCallerAttrs, a)
	}
	sort.Strings(out.PinCallerAttrs)
	return out
}

// queryKey errors mean "execute uncached". reader must be server-derived, never
// caller-supplied, or the key stops being a governance boundary.
func (f *Federator) queryKey(ctx context.Context, p agent.Principal, q FederatedQuery, reader string) (string, error) {
	sync := make(map[string]string, len(q.Targets))
	for _, t := range q.Targets {
		if _, ok := sync[t.Source]; ok {
			continue
		}
		lastSync, err := f.cat.LastSync(ctx, p.Tenant, t.Source)
		if err != nil {
			return "", err
		}
		sync[t.Source] = lastSync.UTC().Format(time.RFC3339Nano)
	}
	links := make([]string, 0, len(q.Links)+len(q.ResolvedLinks))
	for _, l := range q.Links {
		links = append(links, l.Name)
	}
	// A joined read must never share an entry with the unjoined read of the same
	// targets. Link names are omitted: identical sides produce identical rows.
	for _, l := range q.ResolvedLinks {
		links = append(links, "resolved\x1f"+l.LeftSource+"\x1f"+l.LeftField+"\x1f"+l.RightSource+"\x1f"+l.RightField)
	}
	sort.Strings(links)
	scope := append([]string(nil), p.Scope.Sources...)
	sort.Strings(scope)

	// A refused caller keys roleRefused: a hit gates nothing, so the empty role
	// would serve it entries minted before roles existed.
	var role string
	if f.roles != nil {
		var ok bool
		if role, ok = f.roles.Role(p.RoleSubject()); !ok {
			role = roleRefused
		}
	}

	// Fail-closed: uncacheable, or a bound attribute with no value, yields no entry.
	cacheScope := f.scopeFn(p.Tenant)
	if !cacheScope.Cacheable {
		return "", errUncacheable
	}
	var pins map[string]string
	for _, attr := range cacheScope.PinCallerAttrs {
		if attr != pinnableCallerAttr {
			return "", errUncacheable
		}
		if pins == nil {
			pins = make(map[string]string, len(cacheScope.PinCallerAttrs))
		}
		pins[attr] = p.RoleSubject()
	}

	in := cacheKeyInput{
		Tenant: p.Tenant, ScopeAll: p.Scope.All, Scope: scope,
		Targets: normalizeTargets(q.Targets), Links: links, Limit: q.Limit,
		Policy: f.epochFn(p.Tenant), Sync: sync, Reader: reader, Role: role,
		// Same Governors as executeLeg, so the key and the residency check it stands
		// in for on a hit share one wiring.
		Caller: pins, Residency: residencyEpoch(f.gov.Residency, p.Tenant), Aggregate: q.Aggregate,
	}
	b, err := json.Marshal(in) // struct field order + sorted map keys → deterministic
	if err != nil {
		return "", err
	}
	// MarshalJSON redacts filter values, so plaintext operands are folded in
	// separately or value-distinct queries would share a key.
	h := sha256.New()
	h.Write(b)
	if err := writeCanonicalPredicates(h, in.Targets); err != nil {
		return "", err // fail toward miss, never a wrong entry
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// writeCanonicalPredicates folds predicate fields, operators and plaintext values
// into h. Plaintext is consumed only by the hash and never leaves the process.
func writeCanonicalPredicates(h io.Writer, targets []Target) error {
	for ti := range targets {
		fmt.Fprintf(h, "\x00T%s\x1f%s", targets[ti].Source, targets[ti].Object)
		if err := writeFilterNode(h, targets[ti].Predicates.Root); err != nil {
			return err
		}
	}
	return nil
}

func writeFilterNode(h io.Writer, n core.FilterNode) error {
	fmt.Fprintf(h, "\x00N%d\x1f%s\x1f%d", int(n.Op), n.Field, len(n.Values))
	for vi := range n.Values {
		v := n.Values[vi]
		raw, ok := core.UnwrapPlaintext(v)
		if !ok {
			fmt.Fprintf(h, "\x00V%d\x1fnil", int(v.Kind()))
			continue
		}
		switch val := raw.(type) {
		case []byte:
			fmt.Fprintf(h, "\x00V%d\x1f%x", int(v.Kind()), val)
		case string:
			if strings.ContainsAny(val, "\x00\x1f\x1e") {
				fmt.Fprintf(h, "\x00V%d\x1e%d:%s", int(v.Kind()), len(val), val)
			} else {
				fmt.Fprintf(h, "\x00V%d\x1f%s", int(v.Kind()), val)
			}
		case time.Time:
			u := val.UTC()
			fmt.Fprintf(h, "\x00V%d\x1f%d.%09d", int(v.Kind()), u.Unix(), u.Nanosecond())
		default:
			fmt.Fprintf(h, "\x00V%d\x1f%v", int(v.Kind()), val)
		}
	}
	for ci := range n.Children {
		if err := writeFilterNode(h, n.Children[ci]); err != nil {
			return err
		}
	}
	return nil
}

func normalizeTargets(in []Target) []Target {
	out := make([]Target, len(in))
	for i, t := range in {
		fields := append([]string(nil), t.Fields...)
		sort.Strings(fields)
		out[i] = Target{Source: t.Source, Object: t.Object, Predicates: t.Predicates, Fields: fields}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Object < out[j].Object
	})
	return out
}
