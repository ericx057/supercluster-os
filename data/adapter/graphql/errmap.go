package graphql

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// ErrMap never embeds response bodies or GraphQL error messages in surfaced errors.
type ErrMap struct{}

func NewErrMap() *ErrMap { return &ErrMap{} }

func (m *ErrMap) FromStatus(status int) core.ErrorCode {
	switch {
	case status == 0:
		return core.INTERNAL_ERROR
	case status >= 200 && status < 300:
		return core.OK
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return core.PERMISSION_DENIED
	case status == http.StatusRequestTimeout:
		return core.QUERY_TIMEOUT
	case status == http.StatusTooManyRequests:
		return core.RATE_LIMITED
	case status >= 400 && status < 500:
		return core.INVALID_QUERY
	case status >= 500 && status < 600:
		return core.SOURCE_UNAVAILABLE
	default:
		return core.INTERNAL_ERROR
	}
}

func (m *ErrMap) FromStatusWithBody(status int, body []byte) *core.Error {
	code := m.FromStatus(status)
	if code == core.OK {
		if countGraphqlErrors(body) == 0 {
			return nil
		}
		return &core.Error{
			Code:      core.INVALID_QUERY,
			Message:   "graphql_response_errors",
			FieldKeys: []string{"error_count"},
		}
	}
	return core.New(code, "graphql_http_status_"+strconv.Itoa(status))
}

func (m *ErrMap) FromTransport(err error) *core.Error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	return core.Wrap(core.SOURCE_UNAVAILABLE, err)
}

// Parse failures are swallowed on purpose: the body may be attacker-shaped.
func countGraphqlErrors(body []byte) int {
	if len(body) == 0 {
		return 0
	}
	var probe struct {
		Errors []json.RawMessage `json:"errors"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return 0
	}
	return len(probe.Errors)
}
