package mongodb

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type mongoCodedErr struct {
	code int
	msg  string
}

func (e *mongoCodedErr) Error() string { return e.msg }
func (e *mongoCodedErr) Code() int     { return e.code }

func translate(err error) core.ErrorCode {
	m := NewErrMap()
	ce := m.Wrap(err)
	if ce == nil {
		return core.OK
	}
	return ce.Code
}

func TestMongoDB_ErrMap_NativeCodes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		code int
		want core.ErrorCode
		why  string
	}{
		{18, core.PERMISSION_DENIED, "AuthenticationFailed"},
		{13, core.PERMISSION_DENIED, "Unauthorized"},
		{11000, core.INVALID_QUERY, "DuplicateKey"},
		{50, core.QUERY_TIMEOUT, "MaxTimeMSExpired"},
		{10107, core.SOURCE_UNAVAILABLE, "NotWritablePrimary (legacy)"},
		{13435, core.SOURCE_UNAVAILABLE, "NotWritablePrimaryNoSecondaryOk"},
		{13436, core.SOURCE_UNAVAILABLE, "NotPrimaryOrSecondary"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.why, func(t *testing.T) {
			t.Parallel()
			got := translate(&mongoCodedErr{code: tc.code, msg: tc.why})
			if got != tc.want {
				t.Fatalf("Mongo %d (%s) → %v, want %v", tc.code, tc.why, got, tc.want)
			}
		})
	}
}

func TestMongoDB_ErrMap_UnmappedCodeIsInternalError(t *testing.T) {
	t.Parallel()
	got := translate(&mongoCodedErr{code: 99999, msg: "unknown"})
	if got != core.INTERNAL_ERROR {
		t.Fatalf("unmapped Mongo code → %v, want INTERNAL_ERROR", got)
	}
}

func TestMongoDB_ErrMap_ContextSentinels(t *testing.T) {
	t.Parallel()
	if got := translate(context.DeadlineExceeded); got != core.QUERY_TIMEOUT {
		t.Errorf("DeadlineExceeded → %v, want QUERY_TIMEOUT", got)
	}
	if got := translate(context.Canceled); got != core.QUERY_TIMEOUT {
		t.Errorf("Canceled → %v, want QUERY_TIMEOUT", got)
	}
}

func TestMongoDB_ErrMap_NetOpError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		raw  string
		want core.ErrorCode
	}{
		{"connection refused", core.SOURCE_UNAVAILABLE},
		{"connection reset by peer", core.SOURCE_UNAVAILABLE},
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

func TestMongoDB_ErrMap_TopologyStringSubstrings(t *testing.T) {
	t.Parallel()
	cases := []struct {
		raw  string
		want core.ErrorCode
	}{
		{"server selection timeout: no reachable servers", core.SOURCE_UNAVAILABLE},
		{"connection refused while dialing", core.SOURCE_UNAVAILABLE},
		{"connection reset by peer", core.SOURCE_UNAVAILABLE},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.raw, func(t *testing.T) {
			t.Parallel()
			if got := translate(errors.New(tc.raw)); got != tc.want {
				t.Fatalf("naked error %q → %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}

func TestMongoDB_ErrMap_PlainUncodedErrorIsInternalError(t *testing.T) {
	t.Parallel()
	if got := translate(errors.New("just a string")); got != core.INTERNAL_ERROR {
		t.Fatalf("naked error → %v, want INTERNAL_ERROR", got)
	}
}

func TestMongoDB_ErrMap_NilErrorClassifiesAsOK(t *testing.T) {
	t.Parallel()
	if got := translate(nil); got != core.OK {
		t.Fatalf("nil → %v, want OK", got)
	}
}

func TestMongoDB_ErrMap_WrapNilReturnsNil(t *testing.T) {
	t.Parallel()
	m := NewErrMap()
	if got := m.Wrap(nil); got != nil {
		t.Fatalf("Wrap(nil) = %v, want nil", got)
	}
}

func TestMongoDB_ErrMap_CanonicalErrorKeepsItsCode(t *testing.T) {
	t.Parallel()
	src := core.New(core.PERMISSION_DENIED, "already_canonical")
	m := NewErrMap()
	got := m.Wrap(src)
	if got == nil {
		t.Fatal("Wrap returned nil for canonical *core.Error")
	}
	if got.Code != core.PERMISSION_DENIED {
		t.Fatalf("Code = %v, want PERMISSION_DENIED", got.Code)
	}
}
