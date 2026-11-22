package gateway

import (
	"context"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

type ProfileIn struct {
	Tenant         string
	Source         string
	Region         string
	RulesetName    string
	RulesetVersion int64
}

type ProfileOut struct {
	Metrics []Metric
}

type PreviewIn struct {
	Tenant     string
	OperatorID string
	Name       string
	Version    int64
}

type PreviewOut struct {
	Result Preview
}

type StatusIn struct {
	Tenant string
	JobID  string
}

type Core struct {
	tenant       string // used when perPrincipal is false
	perPrincipal bool   // when true, derive the tenant from the verified Principal in ctx
	profiler     Profiler
	previewer    Previewer
	statusReader JobStatusReader
	federator    Federator

	// Zero value leaves ParcelSpend open to any authenticated caller.
	spendIdentityEnabled bool
	spendServiceAgentID  string
}

type CoreOption func(*Core)

// Pass both the A2A_ENABLED posture and the configured id: enabled=false or an empty id
// leaves the guard inert, matching the federator's own service-identity gate.
func WithParcelSpendIdentity(enabled bool, serviceAgentID string) CoreOption {
	return func(c *Core) {
		c.spendIdentityEnabled = enabled
		c.spendServiceAgentID = serviceAgentID
	}
}

// perPrincipal derives the tenant from the verified Principal; the configured tenant is
// still required so an empty value can never silently disable tenancy enforcement.
func NewCore(tenant string, perPrincipal bool, profiler Profiler, previewer Previewer, statusReader JobStatusReader, fed Federator, opts ...CoreOption) (*Core, error) {
	if tenant == "" {
		return nil, core.New(core.INVALID_QUERY, "gateway tenant is required (set GATEWAY_TENANT)")
	}
	if profiler == nil || previewer == nil || statusReader == nil || fed == nil {
		return nil, core.New(core.INVALID_QUERY, "all gateway ports are required")
	}
	c := &Core{tenant: tenant, perPrincipal: perPrincipal, profiler: profiler, previewer: previewer, statusReader: statusReader, federator: fed}
	for _, opt := range opts {
		opt(c)
	}
	return c, nil
}

// The request body tenant is never consulted.
func (c *Core) resolveTenant(ctx context.Context) (string, error) {
	if !c.perPrincipal {
		return c.tenant, nil
	}
	tenant := PrincipalFromContext(ctx).Tenant
	if tenant == "" {
		return "", core.New(core.PERMISSION_DENIED, "authentication required")
	}
	return tenant, nil
}

func (c *Core) resolvePrincipal(ctx context.Context) (agent.Principal, error) {
	tenant, err := c.resolveTenant(ctx)
	if err != nil {
		return agent.Principal{}, err
	}
	return AgentPrincipal(PrincipalFromContext(ctx), tenant)
}

// Agent principals may not touch operator APIs.
func (c *Core) resolveOperatorTenant(ctx context.Context) (string, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return "", err
	}
	if p.IsAgent() {
		return "", core.New(core.PERMISSION_DENIED, "agent principals may not access operator surfaces")
	}
	return p.Tenant, nil
}

func (c *Core) Profile(ctx context.Context, in ProfileIn) (ProfileOut, error) {
	tenant, err := c.resolveOperatorTenant(ctx)
	if err != nil {
		return ProfileOut{}, err
	}
	in.Tenant = tenant
	metrics, err := c.profiler.Profile(ctx, in.Tenant, in.Source, in.Region, in.RulesetName, in.RulesetVersion)
	if err != nil {
		return ProfileOut{}, err
	}
	return ProfileOut{Metrics: metrics}, nil
}

func (c *Core) CleansePreview(ctx context.Context, in PreviewIn) (PreviewOut, error) {
	tenant, err := c.resolveOperatorTenant(ctx)
	if err != nil {
		return PreviewOut{}, err
	}
	in.Tenant = tenant
	preview, err := c.previewer.Preview(ctx, in.Tenant, in.OperatorID, in.Name, in.Version)
	if err != nil {
		return PreviewOut{}, err
	}
	return PreviewOut{Result: preview}, nil
}

func (c *Core) CleanJobStatus(ctx context.Context, in StatusIn) (JobStatus, error) {
	tenant, err := c.resolveOperatorTenant(ctx)
	if err != nil {
		return JobStatus{}, err
	}
	in.Tenant = tenant
	if in.JobID == "" {
		return JobStatus{}, core.New(core.INVALID_QUERY, "job_id is required")
	}
	return c.statusReader.Status(ctx, in.Tenant, in.JobID)
}

func (c *Core) FederatedQuery(ctx context.Context, q FederatedQuery) (FederatedResult, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return FederatedResult{}, err
	}
	return c.federator.FederatedQuery(ctx, p, q)
}

func (c *Core) ParcelIssue(ctx context.Context, q FederatedQuery) (string, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return "", err
	}
	return c.federator.ParcelIssue(ctx, p, q)
}

// The recipient is deliberately not gated here: the port owns every check, and a
// recipient's scope lives only in its own token.
func (c *Core) ParcelHandoff(ctx context.Context, parents []string, to string) (string, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return "", err
	}
	return c.federator.ParcelHandoff(ctx, p, parents, to)
}

// The replayed read runs under this principal, so the ordinary leg gate decides access.
func (c *Core) ParcelOpen(ctx context.Context, wire string) (FederatedResult, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return FederatedResult{}, err
	}
	return c.federator.ParcelOpen(ctx, p, wire)
}

// The redeemer is the caller's own agent id, set by the port, never read from the body.
func (c *Core) ParcelDelegate(ctx context.Context, parents []string, to string) (string, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return "", err
	}
	return c.federator.ParcelDelegate(ctx, p, parents, to)
}

// The asserted redeemer names a principal this plane never authenticated; the port only
// compares it. The identity check runs first so a refusal produces no rows to leak.
func (c *Core) ParcelSpend(ctx context.Context, req ParcelSpendRequest) (FederatedResult, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return FederatedResult{}, err
	}
	spendGuardActive := c.spendIdentityEnabled && c.spendServiceAgentID != ""
	if spendGuardActive && p.AgentID != c.spendServiceAgentID {
		// Byte-identical to the federator's floor message, so probing cannot reveal that an
		// identity check exists.
		return FederatedResult{}, core.New(core.PERMISSION_DENIED, "parcel: caller is not the bearer")
	}
	return c.federator.ParcelSpend(ctx, p, req)
}

// Filtered to the principal's scope: an operator sees every source, an agent only its own.
func (c *Core) Catalog(ctx context.Context) (UnifiedSchema, error) {
	p, err := c.resolvePrincipal(ctx)
	if err != nil {
		return UnifiedSchema{}, err
	}
	return c.federator.Catalog(ctx, p)
}
