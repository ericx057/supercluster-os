package core_test

import (
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestConnectionInterfaceShape(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf((*core.Connection)(nil)).Elem()
	wantMethods := map[string]bool{"ID": true, "Close": true}
	if rt.NumMethod() != len(wantMethods) {
		t.Errorf("Connection has %d methods; want %d", rt.NumMethod(), len(wantMethods))
	}
	for name := range wantMethods {
		if _, ok := rt.MethodByName(name); !ok {
			t.Errorf("Connection missing method %q", name)
		}
	}
}

func TestConnectionIDReturnsString(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf((*core.Connection)(nil)).Elem()
	m, ok := rt.MethodByName("ID")
	if !ok {
		t.Fatal("Connection.ID missing")
	}
	if m.Type.NumOut() != 1 || m.Type.Out(0).Kind() != reflect.String {
		t.Errorf("Connection.ID returns %v; want (string)", m.Type)
	}
}

func TestConnectionCloseReturnsError(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf((*core.Connection)(nil)).Elem()
	m, ok := rt.MethodByName("Close")
	if !ok {
		t.Fatal("Connection.Close missing")
	}
	errIface := reflect.TypeOf((*error)(nil)).Elem()
	if m.Type.NumOut() != 1 || m.Type.Out(0) != errIface {
		t.Errorf("Connection.Close returns %v; want error", m.Type)
	}
}
