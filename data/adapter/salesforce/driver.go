package salesforce

import (
	"context"
	"net/http"
)

// HttpDriver must be safe for concurrent use. On transport error, callers must not touch resp.Body.
type HttpDriver interface {
	Do(ctx context.Context, req *http.Request) (*http.Response, error)
}
