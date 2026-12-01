package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type pgError interface {
	SQLState() string
}

const (
	sqlStateUndefinedColumn    = "42703"
	sqlStateQueryCanceled      = "57014"
	sqlStateAdminShutdown      = "57P01"
	sqlStateCrashShutdown      = "57P02"
	sqlStateCannotConnectNow   = "57P03"
	sqlStateTooManyConnections = "53300"
	sqlStateInFailedTxn        = "25P02"
)

const (
	sqlClassDataException       = "22"
	sqlClassIntegrityViolation  = "23"
	sqlClassInvalidTxnState     = "25"
	sqlClassInvalidAuth         = "28"
	sqlClassConnectionException = "08"
	sqlClassTxnRollback         = "40"
	sqlClassSyntaxOrAccessRule  = "42"
)

func isServerShutdownState(state string) bool {
	return state == sqlStateAdminShutdown || state == sqlStateCrashShutdown || state == sqlStateCannotConnectNow
}

func sqlStateClass(state string) (string, bool) {
	if len(state) < 2 {
		return "", false
	}
	return state[:2], true
}

// Translators run in order and the first match wins: point codes must precede class prefixes.
func RegisterTranslators(m *base.ErrMap) {
	m.Register(pointCodeTranslator)
	m.Register(classTranslator)
	m.Register(contextTranslator)
	m.Register(netTranslator)
	m.Register(eofTranslator)
	m.RegisterMessage(unknownColumnMessage)
}

// Driver text for 42703 can carry values, so the column is named upstream, never here.
func unknownColumnMessage(err error) (string, bool) {
	var pg pgError
	if errors.As(err, &pg) && pg.SQLState() == sqlStateUndefinedColumn {
		return "unknown_column", true
	}
	return "", false
}

func pointCodeTranslator(err error) (core.ErrorCode, bool) {
	var pg pgError
	if !errors.As(err, &pg) {
		return 0, false
	}
	switch pg.SQLState() {
	case sqlStateQueryCanceled:
		return core.QUERY_TIMEOUT, true
	case sqlStateAdminShutdown, sqlStateCrashShutdown, sqlStateCannotConnectNow:
		return core.SOURCE_UNAVAILABLE, true
	case sqlStateTooManyConnections:
		return core.RATE_LIMITED, true
	}
	return 0, false
}

func classTranslator(err error) (core.ErrorCode, bool) {
	var pg pgError
	if !errors.As(err, &pg) {
		return 0, false
	}
	class, ok := sqlStateClass(pg.SQLState())
	if !ok {
		return 0, false
	}
	switch class {
	case sqlClassInvalidAuth:
		return core.PERMISSION_DENIED, true
	case sqlClassConnectionException:
		return core.SOURCE_UNAVAILABLE, true
	case sqlClassSyntaxOrAccessRule:
		return core.INVALID_QUERY, true
	case sqlClassIntegrityViolation:
		return core.INVALID_QUERY, true
	case sqlClassTxnRollback:
		return core.SOURCE_UNAVAILABLE, true
	case sqlClassDataException:
		return core.INVALID_QUERY, true
	}
	return 0, false
}

func contextTranslator(err error) (core.ErrorCode, bool) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return core.QUERY_TIMEOUT, true
	}
	return 0, false
}

func netTranslator(err error) (core.ErrorCode, bool) {
	var netErr *net.OpError
	if !errors.As(err, &netErr) || netErr.Err == nil {
		return 0, false
	}
	msg := strings.ToLower(netErr.Err.Error())
	switch {
	case strings.Contains(msg, "connection refused"):
		return core.SOURCE_UNAVAILABLE, true
	case strings.Contains(msg, "no such host"):
		return core.SOURCE_UNAVAILABLE, true
	case strings.Contains(msg, "i/o timeout"):
		return core.QUERY_TIMEOUT, true
	}
	return 0, false
}

func eofTranslator(err error) (core.ErrorCode, bool) {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return core.SOURCE_UNAVAILABLE, true
	}
	return 0, false
}
