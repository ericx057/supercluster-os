package mysql

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type mysqlError interface {
	MyErrorNumber() uint16
}

const (
	myErrAccessDenied          uint16 = 1045
	myErrUnknownDatabase       uint16 = 1049
	myErrDuplicateEntry        uint16 = 1062
	myErrParse                 uint16 = 1064
	myErrNoSuchTable           uint16 = 1146
	myErrLockWaitTimeout       uint16 = 1205
	myErrDeadlock              uint16 = 1213
	myErrNoReferencedRow       uint16 = 1216
	myErrOptionPreventsStmt    uint16 = 1290
	myErrQueryInterrupted      uint16 = 1317
	myErrClientConnectFailed   uint16 = 2002
	myErrClientServerGone      uint16 = 2006
	myErrClientServerLostQuery uint16 = 2013
)

// Translators run in order and the first match wins: native numbers must precede stdlib sentinels.
func RegisterTranslators(m *base.ErrMap) {
	m.Register(nativeNumberTranslator)
	m.Register(contextTranslator)
	m.Register(netTranslator)
	m.Register(eofTranslator)
}

func nativeNumberTranslator(err error) (core.ErrorCode, bool) {
	var me mysqlError
	if !errors.As(err, &me) {
		return 0, false
	}
	switch me.MyErrorNumber() {
	case myErrAccessDenied:
		return core.PERMISSION_DENIED, true
	case myErrUnknownDatabase:
		return core.SCHEMA_NOT_FOUND, true
	case myErrDuplicateEntry:
		return core.INVALID_QUERY, true
	case myErrParse:
		return core.INVALID_QUERY, true
	case myErrNoSuchTable:
		return core.SCHEMA_OBJECT_GONE, true
	case myErrLockWaitTimeout:
		return core.QUERY_TIMEOUT, true
	case myErrDeadlock:
		return core.SOURCE_UNAVAILABLE, true
	case myErrNoReferencedRow:
		return core.INVALID_QUERY, true
	case myErrOptionPreventsStmt:
		return core.PERMISSION_DENIED, true
	case myErrQueryInterrupted:
		return core.QUERY_TIMEOUT, true
	case myErrClientConnectFailed, myErrClientServerGone, myErrClientServerLostQuery:
		return core.SOURCE_UNAVAILABLE, true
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
