package rest

import (
	"context"
	"net/http"
)

// HttpDriver implementations must be safe for concurrent use. On a transport error callers must not touch resp.Body.
type HttpDriver interface {
	Do(ctx context.Context, req *http.Request) (*http.Response, error)
}
