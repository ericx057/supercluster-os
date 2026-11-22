package sdk

import (
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ResultTooLarge struct {
	Reason       string
	Continuation string
	src          error
}

func (e *ResultTooLarge) Error() string           { return "result_too_large: " + e.Reason }
func (e *ResultTooLarge) Unwrap() error           { return e.src }
func (e *ResultTooLarge) GetContinuation() string { return e.Continuation }

type RateLimited struct {
	Reason       string
	RetryAfterMs int64
	src          error
}

func (e *RateLimited) Error() string          { return "rate_limited: " + e.Reason }
func (e *RateLimited) Unwrap() error          { return e.src }
func (e *RateLimited) GetRetryAfterMs() int64 { return e.RetryAfterMs }

type Quarantined struct {
	Reason string
	src    error
}

func (e *Quarantined) Error() string { return "quarantined: " + e.Reason }
func (e *Quarantined) Unwrap() error { return e.src }

// FromError maps a *core.Error to its typed SDK error; anything else is returned unchanged.
func FromError(err error) error {
	if err == nil {
		return nil
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		return err
	}
	switch ce.Code {
	case core.RESULT_TOO_LARGE:
		return &ResultTooLarge{Reason: ce.Message, src: ce}
	case core.RATE_LIMITED:
		return &RateLimited{Reason: ce.Message, src: ce}
	case core.QUARANTINED:
		return &Quarantined{Reason: ce.Message, src: ce}
	}
	return err
}
