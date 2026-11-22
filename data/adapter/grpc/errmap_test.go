package grpc

import (
	"errors"
	"net"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMapStatus_HappyMapping(t *testing.T) {
	t.Parallel()
	cases := []struct {
		gcode codes.Code
		want  core.ErrorCode
		klass base.ErrorClass
	}{
		{codes.OK, core.OK, base.ErrorClassUnspecified},
		{codes.Canceled, core.QUERY_TIMEOUT, base.ErrorClassTransient},
		{codes.DeadlineExceeded, core.QUERY_TIMEOUT, base.ErrorClassTransient},
		{codes.Unauthenticated, core.PERMISSION_DENIED, base.ErrorClassPermission},
		{codes.PermissionDenied, core.PERMISSION_DENIED, base.ErrorClassPermission},
		{codes.InvalidArgument, core.INVALID_QUERY, base.ErrorClassUnspecified},
		{codes.FailedPrecondition, core.INVALID_QUERY, base.ErrorClassUnspecified},
		{codes.OutOfRange, core.INVALID_QUERY, base.ErrorClassUnspecified},
		{codes.NotFound, core.FEATURE_DISABLED, base.ErrorClassUnspecified},
		{codes.Unimplemented, core.FEATURE_DISABLED, base.ErrorClassUnspecified},
		{codes.AlreadyExists, core.INTERNAL_ERROR, base.ErrorClassUnspecified},
		{codes.ResourceExhausted, core.RATE_LIMITED, base.ErrorClassTransient},
		{codes.Aborted, core.INTERNAL_ERROR, base.ErrorClassProtocol},
		{codes.Unavailable, core.SOURCE_UNAVAILABLE, base.ErrorClassConnection},
		{codes.DataLoss, core.INTERNAL_ERROR, base.ErrorClassProtocol},
		{codes.Internal, core.INTERNAL_ERROR, base.ErrorClassProtocol},
		{codes.Unknown, core.INTERNAL_ERROR, base.ErrorClassProtocol},
	}
	for _, c := range cases {
		t.Run(c.gcode.String(), func(t *testing.T) {
			err := status.Error(c.gcode, "test message")
			ce := MapStatus(err)
			if c.gcode == codes.OK {
				if ce != nil {
					t.Fatalf("OK should map to nil, got %v", ce)
				}
				return
			}
			if ce == nil {
				t.Fatalf("expected *core.Error for %v", c.gcode)
			}
			if ce.Code != c.want {
				t.Errorf("code: got %v, want %v", ce.Code, c.want)
			}
			if got := ClassifyError(err); got != c.klass {
				t.Errorf("class: got %v, want %v", got, c.klass)
			}
		})
	}
}

func TestMapStatus_NilReturnsNil(t *testing.T) {
	t.Parallel()
	if ce := MapStatus(nil); ce != nil {
		t.Errorf("nil → nil expected, got %v", ce)
	}
	if klass := ClassifyError(nil); klass != base.ErrorClassUnspecified {
		t.Errorf("nil class: got %v", klass)
	}
}

func TestMapStatus_TransportError(t *testing.T) {
	t.Parallel()
	cases := []error{
		errors.New("EOF"),
		&net.OpError{Op: "read", Err: errors.New("connection reset")},
		errors.New("tls: handshake failure"),
	}
	for _, in := range cases {
		ce := MapStatus(in)
		if ce == nil {
			t.Fatalf("transport error must not return nil: %v", in)
		}
		if ce.Code != core.SOURCE_UNAVAILABLE {
			t.Errorf("code: got %v, want SOURCE_UNAVAILABLE", ce.Code)
		}
		if got := ClassifyError(in); got != base.ErrorClassConnection {
			t.Errorf("class: got %v, want Connection", got)
		}
	}
}

func TestMapStatus_UnknownCode(t *testing.T) {
	t.Parallel()
	err := status.Error(codes.Code(255), "weird")
	ce := MapStatus(err)
	if ce == nil || ce.Code != core.INTERNAL_ERROR {
		t.Errorf("unknown code: got %v, want INTERNAL_ERROR", ce)
	}
}

func TestClassifyError_TransientCancellation(t *testing.T) {
	t.Parallel()
	if got := ClassifyError(status.Error(codes.Canceled, "")); got != base.ErrorClassTransient {
		t.Errorf("Canceled class: got %v", got)
	}
	if got := ClassifyError(status.Error(codes.DeadlineExceeded, "")); got != base.ErrorClassTransient {
		t.Errorf("DeadlineExceeded class: got %v", got)
	}
}
