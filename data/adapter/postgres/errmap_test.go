package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakePgError struct{ state string }

func (e *fakePgError) SQLState() string { return e.state }
func (e *fakePgError) Error() string    { return "pgerr:" + e.state }

func translate(t *testing.T, err error) *core.Error {
	t.Helper()
	m := base.NewErrMap()
	RegisterTranslators(m)
	return m.WrapTranslate(err)
}

func TestErrMap_class28_permissionDenied(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "28000"})
	if err.Code != core.PERMISSION_DENIED {
		t.Errorf("28000: want PERMISSION_DENIED, got %v", err.Code)
	}
}

func TestErrMap_class28P01_permissionDenied(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "28P01"})
	if err.Code != core.PERMISSION_DENIED {
		t.Errorf("28P01: want PERMISSION_DENIED, got %v", err.Code)
	}
}

func TestErrMap_class08_sourceUnavailable(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "08006"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("08006: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_class08000_sourceUnavailable(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "08000"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("08000: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_57014_queryTimeout(t *testing.T) {
	t.Parallel()
	err := translate(t, &fakePgError{state: "57014"})
	if err.Code != core.QUERY_TIMEOUT {
		t.Errorf("57014: want QUERY_TIMEOUT, got %v", err.Code)
	}
}

func TestErrMap_57P01_sourceUnavailable(t *testing.T) {
	t.Parallel()
	err := translate(t, &fakePgError{state: "57P01"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("57P01: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_57P02_sourceUnavailable(t *testing.T) {
	t.Parallel()
	err := translate(t, &fakePgError{state: "57P02"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("57P02: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_57P03_sourceUnavailable(t *testing.T) {
	t.Parallel()
	err := translate(t, &fakePgError{state: "57P03"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("57P03: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_53300_rateLimited(t *testing.T) {
	t.Parallel()
	err := translate(t, &fakePgError{state: "53300"})
	if err.Code != core.RATE_LIMITED {
		t.Errorf("53300: want RATE_LIMITED, got %v", err.Code)
	}
}

func TestErrMap_class42601_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "42601"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("42601: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_class42501_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "42501"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("42501: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_class42P01_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "42P01"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("42P01: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_class23505_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "23505"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("23505: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_class23503_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "23503"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("23503: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_class40001_sourceUnavailable(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "40001"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("40001: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_class40P01_sourceUnavailable(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "40P01"})
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("40P01: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_class22012_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "22012"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("22012: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_class22001_invalidQuery(t *testing.T) {
	t.Parallel()

	err := translate(t, &fakePgError{state: "22001"})
	if err.Code != core.INVALID_QUERY {
		t.Errorf("22001: want INVALID_QUERY, got %v", err.Code)
	}
}

func TestErrMap_contextDeadlineExceeded(t *testing.T) {
	t.Parallel()
	err := translate(t, context.DeadlineExceeded)
	if err.Code != core.QUERY_TIMEOUT {
		t.Errorf("DeadlineExceeded: want QUERY_TIMEOUT, got %v", err.Code)
	}
}

func TestErrMap_contextCanceled(t *testing.T) {
	t.Parallel()
	err := translate(t, context.Canceled)
	if err.Code != core.QUERY_TIMEOUT {
		t.Errorf("Canceled: want QUERY_TIMEOUT, got %v", err.Code)
	}
}

func TestErrMap_netConnectionRefused(t *testing.T) {
	t.Parallel()
	inner := &net.OpError{
		Op:  "dial",
		Err: errors.New("connection refused"),
	}
	err := translate(t, inner)
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("connection refused: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_netNoSuchHost(t *testing.T) {
	t.Parallel()
	inner := &net.OpError{
		Op:  "dial",
		Err: errors.New("no such host"),
	}
	err := translate(t, inner)
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("no such host: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_netIOTimeout(t *testing.T) {
	t.Parallel()
	inner := &net.OpError{
		Op:  "read",
		Err: errors.New("i/o timeout"),
	}
	err := translate(t, inner)
	if err.Code != core.QUERY_TIMEOUT {
		t.Errorf("i/o timeout: want QUERY_TIMEOUT, got %v", err.Code)
	}
}

func TestErrMap_ioEOF(t *testing.T) {
	t.Parallel()
	err := translate(t, io.EOF)
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("io.EOF: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_ioUnexpectedEOF(t *testing.T) {
	t.Parallel()
	err := translate(t, io.ErrUnexpectedEOF)
	if err.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("io.ErrUnexpectedEOF: want SOURCE_UNAVAILABLE, got %v", err.Code)
	}
}

func TestErrMap_unknownErrorMapsToInternal(t *testing.T) {
	t.Parallel()
	err := translate(t, errors.New("some unknown native error"))
	if err.Code != core.INTERNAL_ERROR {
		t.Errorf("unknown: want INTERNAL_ERROR, got %v", err.Code)
	}
}

func TestErrMap_coreErrorPassThrough(t *testing.T) {
	t.Parallel()
	original := core.New(core.RESULT_TOO_LARGE, "test")
	m := base.NewErrMap()
	RegisterTranslators(m)
	got := m.WrapTranslate(original)
	if got.Code != core.RESULT_TOO_LARGE {
		t.Errorf("pass-through: want RESULT_TOO_LARGE, got %v", got.Code)
	}
}

func TestErrMap_42703_unknownColumnMessage(t *testing.T) {
	t.Parallel()
	err := translate(t, &fakePgError{state: "42703"})
	if err.Code != core.INVALID_QUERY || err.Error() != "INVALID_QUERY: unknown_column" {
		t.Errorf("42703: want INVALID_QUERY: unknown_column, got %v", err)
	}
	if other := translate(t, &fakePgError{state: "42601"}); other.Message != "INVALID_QUERY" {
		t.Errorf("42601 message must stay the code, got %q", other.Message)
	}
}
