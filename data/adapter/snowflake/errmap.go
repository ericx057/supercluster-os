package snowflake

import (
	"context"
	"errors"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type snowflakeError interface {
	error
	SnowflakeNumber() int
	SnowflakeSQLState() string
}

func Translate(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return wrap(core.QUERY_TIMEOUT, "deadline exceeded", err)
	case errors.Is(err, context.Canceled):
		return wrap(core.CONTEXT_CANCELED, "canceled", err)
	}
	var se snowflakeError
	if errors.As(err, &se) {
		return translateCodes(se.SnowflakeNumber(), se.SnowflakeSQLState(), err)
	}
	if number, sqlstate, ok := sdkErrorCodes(err); ok {
		return translateCodes(number, sqlstate, err)
	}
	return wrap(core.INTERNAL_ERROR, "driver error", err)
}

func translateCodes(number int, sqlstate string, err error) error {
	return wrap(mapSnowflakeError(number, sqlstate), fmt.Sprintf("snowflake N=%d S=%s", number, sqlstate), err)
}

// SQLSTATE is checked before Number.
func mapSnowflakeError(number int, sqlstate string) core.ErrorCode {
	switch sqlstate {
	case "28000", "28001":
		return core.PERMISSION_DENIED
	case "22000", "42000":
		return core.INVALID_QUERY
	case "42S02":
		return core.SCHEMA_NOT_FOUND
	case "57014":
		return core.CONTEXT_CANCELED
	}
	switch number {
	case 604:
		return core.QUERY_TIMEOUT
	case 2003:
		return core.SCHEMA_NOT_FOUND
	case 606:
		return core.SOURCE_UNAVAILABLE
	case 390100, 390114, 390143:
		return core.PERMISSION_DENIED
	case 100078:
		return core.RATE_LIMITED
	}
	return core.INTERNAL_ERROR
}

// The message is static so no driver-surfaced value can leak.
func wrap(code core.ErrorCode, stage string, cause error) *core.Error {
	ce := core.Wrap(code, cause)
	ce.Message = fmt.Sprintf("snowflake: %s", stage)
	return ce
}
