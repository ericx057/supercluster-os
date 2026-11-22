// Package oauthbroker stores per-tenant OAuth tokens and refreshes them fail-closed.
// Token material is never logged or included in errors.
package oauthbroker

import (
	"context"
	"time"
)

type Key struct {
	Tenant    string
	Provider  string
	Principal string
}

type Token struct {
	Access  string
	Refresh string
	Expiry  time.Time
	Scopes  []string
}

type TokenStore interface {
	Get(ctx context.Context, k Key) (Token, bool, error)
	Put(ctx context.Context, k Key, t Token) error
	Delete(ctx context.Context, k Key) error
}

func cloneToken(t Token) Token {
	if t.Scopes != nil {
		t.Scopes = append([]string(nil), t.Scopes...)
	}
	return t
}
