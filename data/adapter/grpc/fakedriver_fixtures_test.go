package grpc_test

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/grpc"
)

type conformanceObserver struct{}

func (conformanceObserver) RecordOp(_ context.Context, _ base.OpInfo) {}
func (conformanceObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (conformanceObserver) Log(_ context.Context, _ base.LogLevel, _ string, _ map[string]string) {
}

type conformanceSandbox struct{}

func (conformanceSandbox) Run(ctx context.Context, _ base.Budget, fn func(context.Context) error) error {
	return fn(ctx)
}

type conformanceDriver struct{}

func (conformanceDriver) UnaryInvoke(ctx context.Context, method string, _, _ proto.Message, _ metadata.MD) error {
	if method == "/test.v1.Echo/Slow" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

func (conformanceDriver) NewStream(_ context.Context, _ string, _ proto.Message, _ metadata.MD) (grpc.Stream, error) {
	return nil, errors.New("conformanceDriver: NewStream not used by the conformance suite")
}

func (conformanceDriver) Close() error { return nil }

var _ grpc.Driver = conformanceDriver{}
var _ http.RoundTripper = (*conformanceRoundTripper)(nil)

type conformanceRoundTripper struct{}

func (*conformanceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       http.NoBody,
		Request:    req,
	}, nil
}
