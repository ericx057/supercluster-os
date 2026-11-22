package gateway

import (
	"context"
	"crypto/x509"
	"errors"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Principal struct {
	Subject string
	SAN     string
	Tenant  string // from the verified OIDC tenant claim

	// Empty AgentID means an operator token.
	AgentID        string
	ParentWorkflow string
	JTI            string
	// Needed to apply a rotation watermark in the revocation check.
	IssuedAt     time.Time
	ExpiresAt    time.Time
	ScopeSources []string
	BudgetRPM    int
	BudgetCost   int64
	Class        string
	// Opaque id of the owning user; empty on an unowned agent.
	Owner           string
	ParentAgentID   string
	RootAgentID     string
	DelegationDepth int
	// ParentJTI and RootJTI are the ids of the tokens a subagent was derived
	// from, checked against the JTI revocation set like its own.
	ParentJTI string
	RootJTI   string
	// Set by the listener, never from token claims.
	Channel string
}

// Implementations must reject alg=none, bad signatures, expired tokens and wrong issuers.
type OIDCVerifier interface {
	Verify(ctx context.Context, bearer string) (Principal, error)
}

type Authenticator struct {
	oidc        OIDCVerifier
	allowedSANs map[string]struct{}
	revocations RevocationChecker // nil denies every agent token
}

// An empty allowedSANs is a misconfiguration, not allow-all. A nil rev denies every agent token.
func NewAuthenticator(oidc OIDCVerifier, allowedSANs []string, rev RevocationChecker) (*Authenticator, error) {
	if oidc == nil {
		return nil, core.New(core.PERMISSION_DENIED, "oidc verifier is required")
	}
	if len(allowedSANs) == 0 {
		return nil, core.New(core.PERMISSION_DENIED, "allowed SANs must not be empty")
	}
	set := make(map[string]struct{}, len(allowedSANs))
	for _, s := range allowedSANs {
		set[s] = struct{}{}
	}
	return &Authenticator{oidc: oidc, allowedSANs: set, revocations: rev}, nil
}

// Every denial is PERMISSION_DENIED with a generic message.
const authDeniedMessage = "authentication required"

func (a *Authenticator) Check(ctx context.Context, certs []*x509.Certificate, bearer string) (Principal, error) {
	if len(certs) == 0 {
		return Principal{}, core.New(core.PERMISSION_DENIED, authDeniedMessage)
	}

	leaf := certs[0]
	matchedSAN := ""
	for _, name := range leaf.DNSNames {
		if _, ok := a.allowedSANs[name]; ok {
			matchedSAN = name
			break
		}
	}
	if matchedSAN == "" {
		// URI SANs (e.g. SPIFFE) match the exact url.URL.String() form, so ALLOWED_SANS must
		// use the cert's encoded string.
		for _, uri := range leaf.URIs {
			s := uri.String()
			if _, ok := a.allowedSANs[s]; ok {
				matchedSAN = s
				break
			}
		}
	}
	if matchedSAN == "" {
		return Principal{}, core.New(core.PERMISSION_DENIED, authDeniedMessage)
	}

	p, err := verifyBearer(ctx, a.oidc, a.revocations, bearer)
	if err != nil {
		return Principal{}, err
	}

	out := p
	out.SAN = matchedSAN
	return out, nil
}

func verifyBearer(ctx context.Context, oidc OIDCVerifier, rev RevocationChecker, bearer string) (Principal, error) {
	if bearer == "" {
		return Principal{}, core.New(core.PERMISSION_DENIED, authDeniedMessage)
	}
	p, err := oidc.Verify(ctx, bearer)
	if err != nil {
		var ce *core.Error
		if asCoreError(err, &ce) {
			return Principal{}, ce
		}
		return Principal{}, core.New(core.PERMISSION_DENIED, authDeniedMessage)
	}
	if p.AgentID != "" {
		if rev == nil {
			return Principal{}, core.New(core.PERMISSION_DENIED, "agent tokens require a revocation checker")
		}
		if rev.Revoked(ctx, p.AgentID, p.JTI, p.IssuedAt) {
			return Principal{}, core.New(core.PERMISSION_DENIED, "agent token revoked")
		}
		// A child minted before its ancestor's rotation watermark is refused.
		for _, id := range []string{p.ParentAgentID, p.RootAgentID} {
			if id != "" && rev.Revoked(ctx, id, "", p.IssuedAt) {
				return Principal{}, core.New(core.PERMISSION_DENIED, "agent token revoked")
			}
		}
		// A checker that cannot answer for owners refuses rather than skipping, or swapping one in
		// would silently reopen every disabled user's fleet.
		if p.Owner != "" {
			ownerChecker, ok := rev.(OwnerRevocationChecker)
			if !ok || ownerChecker.OwnerRevoked(ctx, p.Owner) {
				return Principal{}, core.New(core.PERMISSION_DENIED, "agent token revoked")
			}
		}
		// Without this a revoked token could be exchanged for a fresh, unrevoked child.
		for _, jti := range []string{p.ParentJTI, p.RootJTI} {
			if jti != "" && rev.Revoked(ctx, "", jti, time.Time{}) {
				return Principal{}, core.New(core.PERMISSION_DENIED, "agent token revoked")
			}
		}
	}
	p.Channel = "" // claims never choose the channel
	return p, nil
}

func asCoreError(err error, out **core.Error) bool {
	if err == nil {
		return false
	}
	return errors.As(err, out)
}
