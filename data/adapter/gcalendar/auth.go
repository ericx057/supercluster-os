package gcalendar

import (
	"context"
	"net/http"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type TokenSource interface {
	AccessToken(ctx context.Context) (string, error)
}

// Fails closed: on a token-source error the request is aborted, never sent unauthenticated.
type tokenSourceStrategy struct{ ts TokenSource }

func (s tokenSourceStrategy) Apply(ctx context.Context, r *http.Request) error {
	tok, err := s.ts.AccessToken(ctx)
	if err != nil {
		// Never interpolate token material.
		return core.Wrap(core.PERMISSION_DENIED, err)
	}
	r.Header.Set("Authorization", "Bearer "+tok)
	return nil
}
