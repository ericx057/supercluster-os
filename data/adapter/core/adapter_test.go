package core_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAdapterInterfaceShapeIsFrozenAtV1(t *testing.T) {
	t.Parallel()
	var _ core.Adapter = (*fakeAdapter)(nil)

	rt := reflect.TypeOf((*core.Adapter)(nil)).Elem()
	required := []string{
		"ID", "Version", "Capabilities",
		"Connect", "Ping", "HealthCheck", "Close",
		"Introspect",
		"Query", "Mutate",
		"Stream", "Transaction", "Subscribe",
	}
	for _, name := range required {
		if _, ok := rt.MethodByName(name); !ok {
			t.Errorf("Adapter interface missing method %q", name)
		}
	}
}

func TestAdapterMethodsTakeContextFirst(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf((*core.Adapter)(nil)).Elem()
	ctxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	cancellable := []string{
		"Connect", "Ping", "HealthCheck",
		"Introspect", "Query", "Mutate",
		"Stream", "Transaction", "Subscribe",
	}
	for _, name := range cancellable {
		m, ok := rt.MethodByName(name)
		if !ok {
			t.Fatalf("Adapter missing method %q", name)
		}
		if m.Type.NumIn() == 0 {
			t.Errorf("Adapter.%s has no parameters; expected ctx first", name)
			continue
		}
		if m.Type.In(0) != ctxType {
			t.Errorf("Adapter.%s first param is %v, want context.Context",
				name, m.Type.In(0))
		}
	}
}

func TestNonCancellableMethodsDoNotRequireContext(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf((*core.Adapter)(nil)).Elem()
	for _, name := range []string{"ID", "Version", "Capabilities"} {
		m, ok := rt.MethodByName(name)
		if !ok {
			t.Fatalf("Adapter missing method %q", name)
		}
		if m.Type.NumIn() != 0 {
			t.Errorf("Adapter.%s should have no parameters; got %d", name, m.Type.NumIn())
		}
	}
}

type fakeAdapter struct{}

func (*fakeAdapter) ID() core.AdapterID              { return "" }
func (*fakeAdapter) Version() string                 { return "" }
func (*fakeAdapter) Capabilities() core.Capabilities { return core.Capabilities{} }
func (*fakeAdapter) Connect(context.Context, core.ConnectionConfig) (core.Connection, error) {
	return nil, nil
}
func (*fakeAdapter) Ping(context.Context, core.Connection) error { return nil }
func (*fakeAdapter) HealthCheck(context.Context, core.Connection) (core.Health, error) {
	return core.Health{}, nil
}
func (*fakeAdapter) Close(core.Connection) error { return nil }
func (*fakeAdapter) Introspect(context.Context, core.Connection) (core.Schema, error) {
	return core.Schema{}, nil
}
func (*fakeAdapter) Query(context.Context, core.Connection, core.Query) (core.Result, error) {
	return core.Result{}, nil
}
func (*fakeAdapter) Mutate(context.Context, core.Connection, core.Mutation) (core.Result, error) {
	return core.Result{}, nil
}
func (*fakeAdapter) Stream(context.Context, core.Connection, core.Query) (core.ResultStream, error) {
	return nil, nil
}
func (*fakeAdapter) Transaction(context.Context, core.Connection, core.TxnFunc) error {
	return nil
}
func (*fakeAdapter) Subscribe(context.Context, core.Connection, core.Subscription) (core.Watch, error) {
	return nil, nil
}

var _ = time.Second
