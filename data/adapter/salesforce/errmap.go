package salesforce

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// The response body is never embedded in a surfaced error, so payload values cannot leak.
type ErrMap struct{}

func NewErrMap() *ErrMap { return &ErrMap{} }

func (m *ErrMap) FromStatus(status int) core.ErrorCode {
	switch {
	case status == 0:
		return core.INTERNAL_ERROR
	case status >= http.StatusOK && status < http.StatusMultipleChoices:
		return core.OK
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return core.PERMISSION_DENIED
	case status == http.StatusRequestTimeout:
		return core.QUERY_TIMEOUT
	case status == http.StatusTooManyRequests:
		return core.RATE_LIMITED
	case status >= http.StatusBadRequest && status < http.StatusInternalServerError:
		return core.INVALID_QUERY
	case status >= http.StatusInternalServerError:
		return core.SOURCE_UNAVAILABLE
	default:
		return core.INTERNAL_ERROR
	}
}

func (m *ErrMap) FromStatusWithBody(status int, _ []byte) *core.Error {
	code := m.FromStatus(status)
	if code == core.OK {
		return nil
	}
	return core.New(code, "salesforce_http_status_"+strconv.Itoa(status))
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
