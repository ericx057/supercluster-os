package salesforce

import (
	"context"
	"fmt"
	"io"
	"net/http"
)

// Bounds how much of an error body is read before ErrMap discards it.
const errorBodyReadLimit = 4096

func (a *SalesforceAdapter) runWithRetry(ctx context.Context, req *http.Request) (*http.Response, error) {
	drv, ok := a.HttpAdapter.Driver().(HttpDriver)
	if !ok {
		return nil, fmt.Errorf("salesforce: driver type mismatch")
	}
	if rerr := a.HttpAdapter.RateLimit().WaitNonBlocking(ctx); rerr != nil {
		return nil, rerr
	}
	return a.HttpAdapter.RetryPolicy().Do(ctx, req, func(r *http.Request) (*http.Response, error) {
		return drv.Do(ctx, r)
	})
}

func drainAndClose(b io.ReadCloser) {
	if b == nil {
		return
	}
	_, _ = io.Copy(io.Discard, b)
	_ = b.Close()
}
