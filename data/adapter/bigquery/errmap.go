package bigquery

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/api/googleapi"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func Translate(err error) error {
	if err == nil {
		return nil
	}

	// Context sentinels may arrive wrapped in a googleapi.Error; they are the more specific signal, so check them first.
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return wrap(core.QUERY_TIMEOUT, "deadline exceeded", err)
	case errors.Is(err, context.Canceled):
		return wrap(core.CONTEXT_CANCELED, "canceled", err)
	}

	var ge *googleapi.Error
	if errors.As(err, &ge) {
		code := mapHTTP(ge.Code)
		return wrap(code, fmt.Sprintf("HTTP %d", ge.Code), err)
	}

	return wrap(core.INTERNAL_ERROR, "driver error", err)
}

func mapHTTP(httpCode int) core.ErrorCode {
	switch httpCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return core.PERMISSION_DENIED
	case http.StatusNotFound:
		return core.SCHEMA_NOT_FOUND
	case http.StatusRequestTimeout, http.StatusGatewayTimeout:
		return core.QUERY_TIMEOUT
	case http.StatusTooManyRequests:
		return core.RATE_LIMITED
	case http.StatusBadRequest:
		return core.INVALID_QUERY
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		return core.SOURCE_UNAVAILABLE
	}
	return core.INTERNAL_ERROR
}

// The message must be static, never derived from cause, so a row value surfaced by the driver cannot leak.
func wrap(code core.ErrorCode, stage string, cause error) *core.Error {
	ce := core.Wrap(code, cause)
	ce.Message = fmt.Sprintf("bigquery: %s", stage)
	return ce
}
