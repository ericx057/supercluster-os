package mongodb

import (
	"context"
	"errors"
	"net"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type MongoCodedError interface {
	error
	Code() int
}

// MongoDB server error codes, from the server's error_codes.yml.
const (
	mongoCodeUnauthorized                    = 13
	mongoCodeProtocolError                   = 17
	mongoCodeAuthenticationFailed            = 18
	mongoCodeMaxTimeMSExpired                = 50
	mongoCodeNotWritablePrimary              = 10107
	mongoCodeDuplicateKey                    = 11000
	mongoCodeInterruptedAtShutdown           = 11600
	mongoCodeInterruptedDueToReplStateChange = 11602
	mongoCodeNotPrimaryNoSecondaryOk         = 13435
	mongoCodeNotPrimaryOrSecondary           = 13436
)

type ErrMap struct{}

func NewErrMap() *ErrMap { return &ErrMap{} }

func (m *ErrMap) Wrap(err error) *core.Error {
	if err == nil {
		return nil
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}
	code := m.classify(err)
	return core.Wrap(code, err)
}

func (m *ErrMap) classify(err error) core.ErrorCode {
	// First: a DeadlineExceeded can wrap driver text that the substring matchers below would misread.
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return core.QUERY_TIMEOUT
	}

	var coded MongoCodedError
	if errors.As(err, &coded) {
		switch coded.Code() {
		case mongoCodeAuthenticationFailed, mongoCodeUnauthorized:
			return core.PERMISSION_DENIED
		case mongoCodeDuplicateKey:
			return core.INVALID_QUERY
		case mongoCodeMaxTimeMSExpired:
			return core.QUERY_TIMEOUT
		case mongoCodeNotWritablePrimary, mongoCodeNotPrimaryNoSecondaryOk, mongoCodeNotPrimaryOrSecondary:
			return core.SOURCE_UNAVAILABLE
		}
		return core.INTERNAL_ERROR
	}

	var netErr *net.OpError
	if errors.As(err, &netErr) && netErr.Err != nil {
		msg := strings.ToLower(netErr.Err.Error())
		switch {
		case strings.Contains(msg, "connection refused"):
			return core.SOURCE_UNAVAILABLE
		case strings.Contains(msg, "connection reset by peer"):
			return core.SOURCE_UNAVAILABLE
		case strings.Contains(msg, "no such host"):
			return core.SOURCE_UNAVAILABLE
		case strings.Contains(msg, "i/o timeout"):
			return core.QUERY_TIMEOUT
		}
		return core.INTERNAL_ERROR
	}

	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "server selection") && strings.Contains(msg, "timeout"):
		return core.SOURCE_UNAVAILABLE
	case strings.Contains(msg, "no reachable servers"):
		return core.SOURCE_UNAVAILABLE
	case strings.Contains(msg, "connection refused"):
		return core.SOURCE_UNAVAILABLE
	case strings.Contains(msg, "connection reset by peer"):
		return core.SOURCE_UNAVAILABLE
	}
	return core.INTERNAL_ERROR
}
