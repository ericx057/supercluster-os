package grpc

import (
	"context"
	"errors"
	"net"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func TestPoisonClassifier_IsPoisonous(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"ctx.Canceled", context.Canceled, false},
		{"ctx.DeadlineExceeded", context.DeadlineExceeded, false},
		{"grpc.Canceled", status.Error(codes.Canceled, ""), false},
		{"grpc.DeadlineExceeded", status.Error(codes.DeadlineExceeded, ""), false},
		{"grpc.ResourceExhausted", status.Error(codes.ResourceExhausted, ""), false},
		{"grpc.Unavailable", status.Error(codes.Unavailable, ""), true},
		{"grpc.PermissionDenied", status.Error(codes.PermissionDenied, ""), true},
		{"grpc.Internal", status.Error(codes.Internal, ""), true},
		{"net.OpError", &net.OpError{Op: "dial", Err: errors.New("refused")}, true},
		{"plain error", errors.New("EOF"), true},
	}
	p := newPoisonClassifier()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := p.IsPoisonous(c.err); got != c.want {
				t.Errorf("IsPoisonous(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

func TestPoisonClassifier_Class(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		err  error
		want base.ErrorClass
	}{
		{"nil", nil, base.ErrorClassUnspecified},
		{"transient", status.Error(codes.ResourceExhausted, ""), base.ErrorClassTransient},
		{"unavailable", status.Error(codes.Unavailable, ""), base.ErrorClassConnection},
		{"permission", status.Error(codes.PermissionDenied, ""), base.ErrorClassPermission},
		{"internal", status.Error(codes.Internal, ""), base.ErrorClassProtocol},
		{"unknown transport", errors.New("EOF"), base.ErrorClassConnection},
	}
	p := newPoisonClassifier()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := p.Class(c.err); got != c.want {
				t.Errorf("Class(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}
