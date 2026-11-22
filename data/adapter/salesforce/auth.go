package salesforce

import (
	"context"
	"net/http"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Fails closed: on a token-source error the request is aborted, never sent unauthenticated.
type tokenSourceStrategy struct{ tokenSource TokenSource }

func (s tokenSourceStrategy) Apply(ctx context.Context, r *http.Request) error {
	tok, err := s.tokenSource.AccessToken(ctx)
	if err != nil {
		// Never interpolate token material.
		return core.Wrap(core.PERMISSION_DENIED, err)
	}
	r.Header.Set("Authorization", "Bearer "+tok)
	return nil
}
