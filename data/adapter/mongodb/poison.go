package mongodb

import (
	"context"
	"errors"
	"net"
	"strings"
)

func classifyMongoPoison(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}
	var netGenericErr net.Error
	if errors.As(err, &netGenericErr) {
		return true
	}

	var coded interface{ Code() int }
	if errors.As(err, &coded) {
		switch coded.Code() {
		case mongoCodeProtocolError, mongoCodeAuthenticationFailed,
			mongoCodeNotWritablePrimary, mongoCodeNotPrimaryNoSecondaryOk, mongoCodeNotPrimaryOrSecondary,
			mongoCodeInterruptedAtShutdown, mongoCodeInterruptedDueToReplStateChange:
			return true
		}
		return false
	}

	msg := strings.ToLower(err.Error())
	for _, hint := range []string{
		"connection refused",
		"connection reset",
		"no reachable servers",
		"server selection timeout",
	} {
		if strings.Contains(msg, hint) {
			return true
		}
	}
	return false
}
