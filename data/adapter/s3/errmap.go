package s3

import (
	"errors"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Sentinels (errors.Is) match before case-insensitive substrings, which catch SDK
// paths that surface codes as plain strings. Unmatched errors are INTERNAL_ERROR.
type ErrMap struct {
	sentinels []sentinelEntry
	suffixes  []suffixEntry
}

type sentinelEntry struct {
	sentinel error
	code     core.ErrorCode
}

type suffixEntry struct {
	needle string // always lower-case
	code   core.ErrorCode
}

func NewErrMap() *ErrMap {
	return &ErrMap{
		sentinels: []sentinelEntry{
			{ErrNoSuchKey, core.SCHEMA_OBJECT_GONE},
			{ErrNoSuchBucket, core.SCHEMA_OBJECT_GONE},
			{ErrAccessDenied, core.PERMISSION_DENIED},
			{ErrSignatureMismatch, core.PERMISSION_DENIED},
			{ErrInvalidAccessKeyId, core.PERMISSION_DENIED},
			{ErrObjectLockRetained, core.PERMISSION_DENIED},
			{ErrSlowDown, core.RATE_LIMITED},
			{ErrPreconditionFailed, core.INVALID_QUERY},
			{ErrEntityTooLarge, core.RESULT_TOO_LARGE},
			{ErrRequestTimeTooSkewed, core.INTERNAL_ERROR},
			{ErrInternalError, core.SOURCE_UNAVAILABLE},
		},
		suffixes: []suffixEntry{
			{"nosuchkey", core.SCHEMA_OBJECT_GONE},
			{"nosuchbucket", core.SCHEMA_OBJECT_GONE},
			{"accessdenied", core.PERMISSION_DENIED},
			{"signaturedoesnotmatch", core.PERMISSION_DENIED},
			{"invalidaccesskeyid", core.PERMISSION_DENIED},
			{"slowdown", core.RATE_LIMITED},
			{"requesttimeout", core.RATE_LIMITED},
			{"serviceunavailable", core.SOURCE_UNAVAILABLE},
			{"internalerror", core.SOURCE_UNAVAILABLE},
			{"preconditionfailed", core.INVALID_QUERY},
			{"invalidargument", core.INVALID_QUERY},
			{"entitytoolarge", core.RESULT_TOO_LARGE},
			{"bucketalreadyownedbyyou", core.INVALID_QUERY},
			{"requesttimetooskewed", core.INTERNAL_ERROR},
		},
	}
}

// The message is a stable token; the raw error (may hold bucket, key or request IDs)
// stays reachable only via Unwrap.
func (m *ErrMap) Wrap(err error) *core.Error {
	if err == nil {
		return nil
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}

	for _, e := range m.sentinels {
		if errors.Is(err, e.sentinel) {
			return core.Wrap(e.code, err)
		}
	}

	lower := strings.ToLower(err.Error())
	for _, e := range m.suffixes {
		if strings.Contains(lower, e.needle) {
			return core.Wrap(e.code, err)
		}
	}

	return core.Wrap(core.INTERNAL_ERROR, err)
}

func (m *ErrMap) CodeOf(err error) core.ErrorCode {
	if err == nil {
		return core.OK
	}
	return m.Wrap(err).Code
}
