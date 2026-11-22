package salesforce

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestTokenSourceStrategy_AppliesFreshBearer(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://acme.my.salesforce.com", nil)
	s := tokenSourceStrategy{tokenSource: staticTS("TKN-123")}
	if err := s.Apply(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer TKN-123" {
		t.Fatalf("authorization = %q", got)
	}
}

func TestTokenSourceStrategy_FailsClosedOnTokenError(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://acme.my.salesforce.com", nil)
	s := tokenSourceStrategy{tokenSource: errTS{err: errors.New("expired")}}
	err := s.Apply(context.Background(), req)
	if errCode(err) != core.PERMISSION_DENIED {
		t.Fatalf("want PERMISSION_DENIED, got %v", errCode(err))
	}
	if req.Header.Get("Authorization") != "" {
		t.Fatal("must not set a bearer header when the token source fails")
	}
}

func TestConnect_Succeeds(t *testing.T) {
	a := mustNew(t)
	conn, err := a.Connect(context.Background(), validConnConfig())
	if err != nil {
		t.Fatal(err)
	}
	if conn.ID() == "" {
		t.Fatal("empty connection id")
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatal(err)
	}
}

func TestConnect_RejectsMissingTenant(t *testing.T) {
	a := mustNew(t)
	cfg := validConnConfig()
	cfg.Tenant = ""
	if _, err := a.Connect(context.Background(), cfg); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestConnect_RejectsMissingSource(t *testing.T) {
	a := mustNew(t)
	cfg := validConnConfig()
	cfg.SourceID = ""
	if _, err := a.Connect(context.Background(), cfg); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestConnect_RejectsBadConfig(t *testing.T) {
	a := mustNew(t)
	cfg := core.ConnectionConfig{Tenant: "t", SourceID: "s", Options: map[string]string{}}
	if _, err := a.Connect(context.Background(), cfg); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("code=%v", errCode(err))
	}
}

func TestPingAndHealth(t *testing.T) {
	a := mustNew(t)
	conn, err := a.Connect(context.Background(), validConnConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("ping: %v", err)
	}
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil || h.Status != core.HealthHealthy {
		t.Fatalf("health=%+v err=%v", h, err)
	}
	_ = a.Close(conn)
	if err := a.Ping(context.Background(), conn); errCode(err) != core.INVALID_QUERY {
		t.Fatalf("ping after close code=%v", errCode(err))
	}
}
