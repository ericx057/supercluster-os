package federation

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/federation/pool"
	agent "github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func operatorPrincipal(tenant string) agent.Principal {
	return agent.Principal{Tenant: tenant, Scope: agent.Scope{All: true}}
}

var testPrincipal = agent.Principal{Tenant: "acme", Scope: agent.Scope{All: true}, Class: agent.ClassBatch}

func testPool(t *testing.T) *pool.Pool {
	t.Helper()
	p, err := pool.New(64)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
