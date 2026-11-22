package zendesk

import (
	"context"
	"io"
	"net/http"
)

func (s *zendeskSource) runWithRetry(ctx context.Context, req *http.Request) (*http.Response, error) {
	drv := s.HttpAdapter.Driver().(HttpDriver)
	if rerr := s.HttpAdapter.RateLimit().WaitNonBlocking(ctx); rerr != nil {
		return nil, rerr
	}
	return s.HttpAdapter.RetryPolicy().Do(ctx, req, func(r *http.Request) (*http.Response, error) {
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
