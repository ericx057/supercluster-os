package grpc

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type poisonClassifier struct{}

func newPoisonClassifier() *poisonClassifier { return &poisonClassifier{} }

func (p *poisonClassifier) Class(err error) base.ErrorClass {
	return ClassifyError(err)
}

// Transient codes and local context cancellations do not count toward the poisoned streak.
func (p *poisonClassifier) IsPoisonous(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	switch ClassifyError(err) {
	case base.ErrorClassConnection, base.ErrorClassPermission, base.ErrorClassProtocol:
		return true
	default:
		return false
	}
}
