package mysql

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeMyError struct{ num uint16 }

func (e *fakeMyError) Error() string         { return "mysql_native_error" }
func (e *fakeMyError) MyErrorNumber() uint16 { return e.num }

func translate(err error) core.ErrorCode {
	m := base.NewErrMap()
	RegisterTranslators(m)
	return m.Translate(err)
}

func TestMySQL_ErrMap_NativeNumbers(t *testing.T) {
	t.Parallel()
	cases := []struct {
		num  uint16
		want core.ErrorCode
		why  string
	}{
		{1045, core.PERMISSION_DENIED, "ER_ACCESS_DENIED_ERROR"},
		{1049, core.SCHEMA_NOT_FOUND, "ER_BAD_DB_ERROR"},
		{1062, core.INVALID_QUERY, "ER_DUP_ENTRY (unique violation)"},
		{1064, core.INVALID_QUERY, "ER_PARSE_ERROR"},
		{1146, core.SCHEMA_OBJECT_GONE, "ER_NO_SUCH_TABLE"},
		{1205, core.QUERY_TIMEOUT, "ER_LOCK_WAIT_TIMEOUT"},
		{1213, core.SOURCE_UNAVAILABLE, "ER_LOCK_DEADLOCK (transient/retryable)"},
		{1216, core.INVALID_QUERY, "ER_NO_REFERENCED_ROW (FK violation)"},
		{1290, core.PERMISSION_DENIED, "ER_OPTION_PREVENTS_STATEMENT (read-only)"},
		{1317, core.QUERY_TIMEOUT, "ER_QUERY_INTERRUPTED (KILL QUERY)"},
		{2002, core.SOURCE_UNAVAILABLE, "CR_CONNECTION_ERROR"},
		{2006, core.SOURCE_UNAVAILABLE, "CR_SERVER_GONE_ERROR"},
		{2013, core.SOURCE_UNAVAILABLE, "CR_SERVER_LOST"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.why, func(t *testing.T) {
			t.Parallel()
			got := translate(&fakeMyError{num: tc.num})
			if got != tc.want {
				t.Fatalf("MySQL %d (%s) → %v, want %v", tc.num, tc.why, got, tc.want)
			}
		})
	}
}

func TestMySQL_ErrMap_UnmappedNumberIsInternalError(t *testing.T) {
	t.Parallel()
	got := translate(&fakeMyError{num: 9999})
	if got != core.INTERNAL_ERROR {
		t.Fatalf("unmapped MySQL number → %v, want INTERNAL_ERROR", got)
	}
}

func TestMySQL_ErrMap_ContextSentinels(t *testing.T) {
	t.Parallel()
	if got := translate(context.DeadlineExceeded); got != core.QUERY_TIMEOUT {
		t.Errorf("DeadlineExceeded → %v, want QUERY_TIMEOUT", got)
	}
	if got := translate(context.Canceled); got != core.QUERY_TIMEOUT {
		t.Errorf("Canceled → %v, want QUERY_TIMEOUT", got)
	}
}

func TestMySQL_ErrMap_EOFSentinels(t *testing.T) {
	t.Parallel()
	if got := translate(io.EOF); got != core.SOURCE_UNAVAILABLE {
		t.Errorf("io.EOF → %v, want SOURCE_UNAVAILABLE", got)
	}
	if got := translate(io.ErrUnexpectedEOF); got != core.SOURCE_UNAVAILABLE {
		t.Errorf("ErrUnexpectedEOF → %v, want SOURCE_UNAVAILABLE", got)
	}
}

func TestMySQL_ErrMap_NetOpError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		raw  string
		want core.ErrorCode
	}{
		{"connection refused", core.SOURCE_UNAVAILABLE},
		{"no such host", core.SOURCE_UNAVAILABLE},
		{"i/o timeout", core.QUERY_TIMEOUT},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.raw, func(t *testing.T) {
			t.Parallel()
			err := &net.OpError{Op: "read", Err: errors.New(tc.raw)}
			if got := translate(err); got != tc.want {
				t.Fatalf("net.OpError(%q) → %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestMySQL_ErrMap_NetOpError_UnknownIsInternal(t *testing.T) {
	t.Parallel()
	err := &net.OpError{Op: "read", Err: errors.New("something we have never seen")}
	if got := translate(err); got != core.INTERNAL_ERROR {
		t.Fatalf("unknown net.OpError substring → %v, want INTERNAL_ERROR", got)
	}
}

func TestMySQL_ErrMap_UnrecognizedErrorMapsToInternal(t *testing.T) {
	t.Parallel()
	if got := translate(errors.New("just a string")); got != core.INTERNAL_ERROR {
		t.Fatalf("naked error → %v, want INTERNAL_ERROR", got)
	}
}

func TestMySQL_ErrMap_NilMapsToOK(t *testing.T) {
	t.Parallel()
	if got := translate(nil); got != core.OK {
		t.Fatalf("nil → %v, want OK", got)
	}
}
