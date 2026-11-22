package graphql

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return false }

var _ net.Error = timeoutErr{}

func TestPoison_IsPoisonous(t *testing.T) {
	p := newPoisonClassifier()
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"context_canceled", context.Canceled, false},
		{"context_deadline", context.DeadlineExceeded, false},
		{"net_timeout", timeoutErr{}, true},
		{"tls_error", errors.New("tls: bad record MAC"), true},
		{"x509_error", errors.New("x509: certificate has expired"), true},
		{"broken_pipe", errors.New("write tcp 1.2.3.4: broken pipe"), true},
		{"connection_reset", errors.New("read tcp 1.2.3.4: connection reset by peer"), true},
		{"no_route", errors.New("dial tcp: no route to host"), true},
		{"connection_refused", errors.New("connection refused"), true},
		{"unrelated_error", errors.New("eof"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.IsPoisonous(tc.err); got != tc.want {
				t.Fatalf("IsPoisonous=%v want %v", got, tc.want)
			}
		})
	}
}

func TestPoison_MapError(t *testing.T) {
	p := newPoisonClassifier()
	if p.MapError(nil) != nil {
		t.Fatal("nil maps to nil")
	}
	if got := p.MapError(context.Canceled); got == nil || got.Code != core.QUERY_TIMEOUT {
		t.Fatalf("ctx canceled → %v want QUERY_TIMEOUT", got)
	}
	if got := p.MapError(context.DeadlineExceeded); got == nil || got.Code != core.QUERY_TIMEOUT {
		t.Fatalf("deadline → %v want QUERY_TIMEOUT", got)
	}
	if got := p.MapError(errors.New("anything else")); got == nil || got.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("generic → %v want SOURCE_UNAVAILABLE", got)
	}
}

func TestPoison_NetErrTimeoutBeforeStringFallback(t *testing.T) {
	p := newPoisonClassifier()
	wrapped := &net.OpError{Op: "read", Net: "tcp", Err: timeoutErr{}}
	if !p.IsPoisonous(wrapped) {
		t.Fatal("net.OpError wrapping timeoutErr must be poisonous")
	}
	_ = time.Now()
}
