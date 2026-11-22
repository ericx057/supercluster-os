package residency

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Allowed=false is a policy no, not an error; errors are infrastructure failures only.
type Enforcer interface {
	CheckRegistration(ctx context.Context, tenant string, sourceRegion Region) (Decision, error)
	CheckConnect(ctx context.Context, tenant string, sourceRegion Region) (Decision, error)
	CheckAuditExport(ctx context.Context, tenant string, exportRegion Region) (Decision, error)
	CheckRequest(ctx context.Context, tenant string, requestRegion Region) (Decision, error)
}

type EnforcerOption func(*DefaultEnforcer) error

func WithEnforcerClock(c func() time.Time) EnforcerOption {
	return func(e *DefaultEnforcer) error {
		if c == nil {
			return core.New(core.INVALID_QUERY, "enforcer: nil clock")
		}
		e.clock = c
		return nil
	}
}

func WithEnforcerIDFunc(f func() string) EnforcerOption {
	return func(e *DefaultEnforcer) error {
		if f == nil {
			return core.New(core.INVALID_QUERY, "enforcer: nil id func")
		}
		e.newEventID = f
		return nil
	}
}

type DefaultEnforcer struct {
	store      PolicyStore
	sink       Sink
	clock      func() time.Time
	newEventID func() string
}

var _ Enforcer = (*DefaultEnforcer)(nil)

func NewDefaultEnforcer(store PolicyStore, sink Sink, opts ...EnforcerOption) (*DefaultEnforcer, error) {
	if store == nil {
		return nil, core.New(core.INVALID_QUERY, "enforcer: nil store")
	}
	if sink == nil {
		return nil, core.New(core.INVALID_QUERY, "enforcer: nil sink")
	}
	e := &DefaultEnforcer{
		store:      store,
		sink:       sink,
		clock:      time.Now,
		newEventID: defaultID,
	}
	for _, opt := range opts {
		if err := opt(e); err != nil {
			return nil, err
		}
	}
	return e, nil
}

// Disambiguates fallback IDs across processes when crypto/rand fails.
var processStartNanos = time.Now().UnixNano()

const eventIDRandomBytes = 8

// Shared so instances in one process cannot collide on event IDs.
var defaultID = defaultIDFunc()

func defaultIDFunc() func() string {
	var counter uint64
	return func() string {
		n := atomic.AddUint64(&counter, 1)
		var raw [eventIDRandomBytes]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return fmt.Sprintf("evt-%d-%d", n, processStartNanos)
		}
		return fmt.Sprintf("evt-%d-%s", n, hex.EncodeToString(raw[:]))
	}
}

// Pinned reason strings: tests and operators depend on these never changing.
const (
	reasonNoPolicy         = "residency: no policy registered for tenant"
	reasonStoreFailure     = "residency: policy store failure"
	reasonSinkFailure      = "residency: sink failure"
	reasonRegistrationDeny = "residency: source region not in allowed_regions"
	reasonConnectDeny      = "residency: connect target region not in allowed_regions"
	reasonAuditExportDeny  = "residency: audit export region not allowed"
	reasonRequestDeny      = "residency: request region not in allowed_regions"
)

func (e *DefaultEnforcer) CheckRegistration(ctx context.Context, tenant string, region Region) (Decision, error) {
	return e.run(ctx, tenant, region, ViolationRegistration, reasonRegistrationDeny, func(p ResidencyPolicy, r Region) bool {
		return p.Allows(r)
	})
}

func (e *DefaultEnforcer) CheckConnect(ctx context.Context, tenant string, region Region) (Decision, error) {
	return e.run(ctx, tenant, region, ViolationConnect, reasonConnectDeny, func(p ResidencyPolicy, r Region) bool {
		return p.Allows(r)
	})
}

func (e *DefaultEnforcer) CheckAuditExport(ctx context.Context, tenant string, region Region) (Decision, error) {
	return e.run(ctx, tenant, region, ViolationAuditExport, reasonAuditExportDeny, func(p ResidencyPolicy, r Region) bool {
		return p.AllowsAuditExport(r)
	})
}

func (e *DefaultEnforcer) CheckRequest(ctx context.Context, tenant string, region Region) (Decision, error) {
	return e.run(ctx, tenant, region, ViolationRequest, reasonRequestDeny, func(p ResidencyPolicy, r Region) bool {
		return p.Allows(r)
	})
}

func (e *DefaultEnforcer) run(
	ctx context.Context,
	tenant string,
	region Region,
	kind ViolationKind,
	denyReason string,
	allow func(ResidencyPolicy, Region) bool,
) (Decision, error) {
	if strings.TrimSpace(tenant) == "" {
		return Decision{}, core.New(core.INVALID_QUERY, "enforcer: empty tenant")
	}
	if err := region.Validate(); err != nil {
		return Decision{}, err
	}
	if err := ctxErr(ctx); err != nil {
		return Decision{}, err
	}

	policy, getErr := e.store.Get(ctx, tenant)
	if getErr != nil {
		dec, propErr := e.handleStoreError(getErr, tenant, region)
		// propErr is the root cause; emitErr explains why the audit chain is silent.
		emitErr := e.emit(ctx, dec)
		return dec, errors.Join(propErr, emitErr)
	}

	allowed := allow(policy, region)
	var dec Decision
	if allowed {
		dec = Allow(tenant, region)
	} else {
		dec = Deny(tenant, region, kind, denyReason, RedirectHint{Region: policy.Primary})
	}

	if err := e.emit(ctx, dec); err != nil {
		// Never proceed on an unaudited allow.
		if dec.Allowed {
			dec = Decision{
				Allowed: false,
				Kind:    ViolationUnspecified,
				Reason:  reasonSinkFailure,
				Tenant:  tenant,
				Region:  region,
			}
		}
		return dec, err
	}
	return dec, nil
}

// An unregistered tenant is a plain deny; a store I/O failure is deny plus error.
func (e *DefaultEnforcer) handleStoreError(getErr error, tenant string, region Region) (Decision, error) {
	var coreErr *core.Error
	if errors.As(getErr, &coreErr) && coreErr.Code == core.SOURCE_NOT_FOUND {
		return Decision{
			Allowed: false,
			Kind:    ViolationUnspecified,
			Reason:  reasonNoPolicy,
			Tenant:  tenant,
			Region:  region,
		}, nil
	}
	return Decision{
		Allowed: false,
		Kind:    ViolationUnspecified,
		Reason:  reasonStoreFailure,
		Tenant:  tenant,
		Region:  region,
	}, getErr
}

func (e *DefaultEnforcer) emit(ctx context.Context, dec Decision) error {
	ev := NewResidencyDecisionEvent(e.newEventID(), dec, e.clock())
	return e.sink.OnDecision(ctx, ev)
}
