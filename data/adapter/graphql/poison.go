package graphql

import (
	"context"
	"errors"
	"net"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type poisonClassifier struct{}

func newPoisonClassifier() *poisonClassifier { return &poisonClassifier{} }

// Context cancellation and deadlines are caller-induced, so they are not poisonous.
func (p *poisonClassifier) IsPoisonous(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "tls"),
		strings.Contains(msg, "x509"),
		strings.Contains(msg, "broken pipe"),
		strings.Contains(msg, "connection reset"),
		strings.Contains(msg, "no route to host"),
		strings.Contains(msg, "connection refused"):
		return true
	}
	return false
}

func (p *poisonClassifier) MapError(err error) *core.Error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return core.Wrap(core.QUERY_TIMEOUT, err)
	}
	return core.Wrap(core.SOURCE_UNAVAILABLE, err)
}
