package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

func childPayload(now func() time.Time) map[string]any {
	p := validPayload(now)
	p["tenant"] = "acme"
	p["agent_id"] = "sub-1"
	p["agent_scope"] = []string{"tickets"}
	p["parent_agent_id"] = "root"
	p["root_agent_id"] = "root"
	p["delegation_depth"] = 1
	p["parent_workflow"] = "root"
	p["parent_jti"] = "root-jti"
	p["root_jti"] = "root-jti"
	return p
}

func TestVerify_DelegationClaimsNeedAcceptDelegation(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	tok := signRS256(t, key, validHeader(kid), childPayload(v.Now))
	if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ErrDelegationRefused) {
		t.Fatalf("delegation off: got %v, want ErrDelegationRefused", err)
	}
	v.AcceptDelegation = true
	p, err := v.Verify(context.Background(), tok)
	if err != nil {
		t.Fatalf("delegation on: %v", err)
	}
	if p.ParentAgentID != "root" || p.RootAgentID != "root" || p.DelegationDepth != 1 || p.ParentWorkflow != "root" {
		t.Fatalf("lineage not carried: %+v", p)
	}
	ap, err := AgentPrincipal(p, "acme")
	if err != nil || ap.RoleSubject() != "root" {
		t.Fatalf("AgentPrincipal: %+v %v", ap, err)
	}
}

func TestVerify_InconsistentLineageRefused(t *testing.T) {
	v, key, kid := newTestVerifier(t)
	v.AcceptDelegation = true
	for name, mut := range map[string]func(map[string]any){
		"depth over cap":      func(p map[string]any) { p["delegation_depth"] = 3 },
		"missing root":        func(p map[string]any) { delete(p, "root_agent_id") },
		"own parent":          func(p map[string]any) { p["agent_id"] = "root" },
		"operator shape":      func(p map[string]any) { delete(p, "agent_id") },
		"no inherited cohort": func(p map[string]any) { delete(p, "parent_workflow") },
		"no parent token id":  func(p map[string]any) { delete(p, "parent_jti") },
		"no root token id":    func(p map[string]any) { delete(p, "root_jti") },
	} {
		t.Run(name, func(t *testing.T) {
			p := childPayload(v.Now)
			mut(p)
			if _, err := v.Verify(context.Background(), signRS256(t, key, validHeader(kid), p)); !errors.Is(err, ErrTokenMalformed) {
				t.Fatalf("got %v, want ErrTokenMalformed", err)
			}
		})
	}
}

func TestAuthenticator_RevokedAncestorDeniesChild(t *testing.T) {
	child := Principal{Subject: "s", Tenant: "t", AgentID: "g", JTI: "j", ScopeSources: []string{"src"},
		ParentAgentID: "c", RootAgentID: "r", DelegationDepth: 2, ParentWorkflow: "r"}
	v := verifierFunc(func(context.Context, string) (Principal, error) { return child, nil })
	for _, revoked := range []string{"g", "c", "r"} {
		a, err := NewAuthenticator(v, []string{"agent.example.com"}, staticRevocations{agents: map[string]bool{revoked: true}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Check(context.Background(), agentCertChain(t), "b"); err == nil {
			t.Fatalf("revoking %q must refuse the grandchild", revoked)
		}
	}
	a, _ := NewAuthenticator(v, []string{"agent.example.com"}, staticRevocations{agents: map[string]bool{"sibling": true}})
	if _, err := a.Check(context.Background(), agentCertChain(t), "b"); err != nil {
		t.Fatalf("an unrelated revocation must not refuse the grandchild: %v", err)
	}
}

func TestAuthenticator_RevokedSourceTokenDeniesChild(t *testing.T) {
	grand := Principal{Subject: "s", Tenant: "t", AgentID: "g", JTI: "g-jti", ScopeSources: []string{"src"},
		ParentAgentID: "c", RootAgentID: "r", DelegationDepth: 2, ParentWorkflow: "r",
		ParentJTI: "c-jti", RootJTI: "r-jti"}
	v := verifierFunc(func(context.Context, string) (Principal, error) { return grand, nil })
	for _, jti := range []string{"c-jti", "r-jti"} {
		a, err := NewAuthenticator(v, []string{"agent.example.com"}, staticRevocations{jtis: map[string]bool{jti: true}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Check(context.Background(), agentCertChain(t), "b"); err == nil {
			t.Fatalf("revoking token %q must refuse the grandchild", jti)
		}
	}
}

func TestAuthenticator_RootRotationDeniesOlderChildren(t *testing.T) {
	rotated := time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return rotated.Add(time.Minute) }
	rev, err := NewCachedRevocations(func(context.Context) (RevocationSet, error) {
		return RevocationSet{NotBefore: map[string]time.Time{"r": rotated}}, nil
	}, time.Second, time.Hour, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := rev.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		iat  time.Time
		want bool
	}{{rotated.Add(-time.Second), false}, {rotated, true}} {
		child := Principal{Subject: "s", Tenant: "t", AgentID: "c", JTI: "j", ScopeSources: []string{"src"}, IssuedAt: tt.iat,
			ParentAgentID: "r", RootAgentID: "r", DelegationDepth: 1, ParentWorkflow: "r", ParentJTI: "rj", RootJTI: "rj"}
		a, err := NewAuthenticator(verifierFunc(func(context.Context, string) (Principal, error) { return child, nil }),
			[]string{"agent.example.com"}, rev)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Check(context.Background(), agentCertChain(t), "b"); (err == nil) != tt.want {
			t.Fatalf("child iat %v vs rotation %v: admitted=%v, want %v", tt.iat, rotated, err == nil, tt.want)
		}
	}
}
