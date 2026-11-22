package dynamodb

import (
	"context"
	"errors"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type awsErrorView interface {
	ErrorCode() string
}

type retryHinted interface {
	RetryAfter() time.Duration
}

type cancellationReasonsView interface {
	CancellationReasons() []string
}

type ErrMap struct{}

func NewErrMap() *ErrMap { return &ErrMap{} }

// Without a floor a zero hint would drop retry_after from the envelope.
const retryAfterFloor = 1 * time.Second

// Fixed text so SDK error messages never reach the agent; the cause stays under Unwrap.
const internalUnmappedToken = "dynamodb_internal_unmapped"

func (m *ErrMap) Translate(err error) error {
	if err == nil {
		return nil
	}

	var ce *core.Error
	if errors.As(err, &ce) {
		return ce
	}

	// Context errors win over awsErrorView.
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}

	var aws awsErrorView
	if errors.As(err, &aws) {
		code, retryNeeded, mapped := translateAWSCode(aws.ErrorCode())
		if !mapped {
			// Unknown code: never guess a category.
			return wrapInternalUnmapped(err)
		}
		if retryNeeded {
			return core.Wrap(code, err,
				core.Field{Key: "retry_after", Value: retryAfterDuration(err).String()},
			)
		}
		return core.Wrap(code, err)
	}

	return wrapInternalUnmapped(err)
}

func (m *ErrMap) Wrap(err error) error { return m.Translate(err) }

// core has no CONFLICT/TRANSIENT/NOT_FOUND codes: conflicts map to INVALID_QUERY,
// transient 5xx to SOURCE_UNAVAILABLE, missing tables to SCHEMA_NOT_FOUND.
func translateAWSCode(code string) (mapped core.ErrorCode, retry bool, ok bool) {
	switch code {
	case "ProvisionedThroughputExceededException":
		return core.RATE_LIMITED, true, true
	case "ThrottlingException":
		return core.RATE_LIMITED, true, true
	case "RequestLimitExceeded":
		return core.RATE_LIMITED, true, true

	case "ResourceNotFoundException":
		return core.SCHEMA_NOT_FOUND, false, true

	case "ConditionalCheckFailedException":
		return core.INVALID_QUERY, false, true
	case "TransactionCanceledException":
		return core.INVALID_QUERY, false, true
	case "TransactionConflictException":
		return core.INVALID_QUERY, false, true

	case "ValidationException":
		return core.INVALID_QUERY, false, true

	case "AccessDeniedException":
		return core.PERMISSION_DENIED, false, true
	case "UnrecognizedClientException":
		return core.PERMISSION_DENIED, false, true

	case "InternalServerError":
		return core.SOURCE_UNAVAILABLE, false, true
	case "ServiceUnavailableException":
		return core.SOURCE_UNAVAILABLE, false, true

	case "ItemCollectionSizeLimitExceededException":
		return core.RESULT_TOO_LARGE, false, true
	}
	return 0, false, false
}

func retryAfterDuration(err error) time.Duration {
	var hinted retryHinted
	if errors.As(err, &hinted) {
		if d := hinted.RetryAfter(); d > 0 {
			return d
		}
	}
	return retryAfterFloor
}

func wrapInternalUnmapped(err error) *core.Error {
	wrapped := core.Wrap(core.INTERNAL_ERROR, err)
	wrapped.Message = internalUnmappedToken
	return wrapped
}
