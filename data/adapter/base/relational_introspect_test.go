package base_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeDialect struct {
	objects []base.RawObject
	cols    []base.RawColumn
	err     error
}

func (d *fakeDialect) ListObjects(_ context.Context, _ core.Connection) ([]base.RawObject, error) {
	if d.err != nil {
		return nil, d.err
	}
	return d.objects, nil
}

func (d *fakeDialect) ListColumns(_ context.Context, _ core.Connection) ([]base.RawColumn, error) {
	if d.err != nil {
		return nil, d.err
	}
	return d.cols, nil
}

func TestRelational_Introspect_NormalisesObjectKinds(t *testing.T) {
	t.Parallel()
	d := &fakeDialect{
		objects: []base.RawObject{
			{Schema: "public", Name: "users", Kind: "table"},
			{Schema: "public", Name: "user_view", Kind: "view"},
			{Schema: "ext", Name: "remote_logs", Kind: "foreign_table"},
		},
	}
	got, err := base.RunIntrospect(context.Background(), nil, d, base.IntrospectMeta{
		TenantID: "t1", SourceID: "s1", AdapterID: "postgres", AdapterVersion: "v1",
	})
	if err != nil {
		t.Fatalf("RunIntrospect: %v", err)
	}
	if got.TenantID != "t1" || got.SourceID != "s1" {
		t.Errorf("meta not propagated: tenant=%q source=%q", got.TenantID, got.SourceID)
	}
	if string(got.AdapterID) != "postgres" || got.AdapterVersion != "v1" {
		t.Errorf("adapter meta not propagated: %q / %q", got.AdapterID, got.AdapterVersion)
	}
	if len(got.Objects) != 3 {
		t.Fatalf("want 3 objects, got %d", len(got.Objects))
	}
	kinds := map[string]string{}
	for _, o := range got.Objects {
		kinds[o.Name] = o.Kind
	}
	if kinds["users"] != "table" || kinds["user_view"] != "view" || kinds["remote_logs"] != "foreign_table" {
		t.Errorf("Kinds not preserved: %+v", kinds)
	}
}

func TestRelational_Introspect_AttachesColumnsToObject(t *testing.T) {
	t.Parallel()
	d := &fakeDialect{
		objects: []base.RawObject{
			{Schema: "public", Name: "users", Kind: "table"},
			{Schema: "public", Name: "orders", Kind: "table"},
		},
		cols: []base.RawColumn{
			{Schema: "public", Object: "users", Name: "id", DataType: "int8", Nullable: false},
			{Schema: "public", Object: "users", Name: "email", DataType: "text", Nullable: true},
			{Schema: "public", Object: "orders", Name: "id", DataType: "int8", Nullable: false},
		},
	}
	s, err := base.RunIntrospect(context.Background(), nil, d, base.IntrospectMeta{TenantID: "t", SourceID: "s"})
	if err != nil {
		t.Fatalf("RunIntrospect: %v", err)
	}
	byName := map[string]core.SchemaObject{}
	for _, o := range s.Objects {
		byName[o.Name] = o
	}
	if got := len(byName["users"].Columns); got != 2 {
		t.Errorf("users columns = %d, want 2", got)
	}
	if got := len(byName["orders"].Columns); got != 1 {
		t.Errorf("orders columns = %d, want 1", got)
	}
	for _, c := range byName["users"].Columns {
		if c.Name == "email" && !c.Nullable {
			t.Error("users.email Nullable not propagated")
		}
		if c.Name == "id" && c.Nullable {
			t.Error("users.id Nullable false not propagated")
		}
	}
}

func TestRelational_Introspect_EmptyDialectProducesEmptySchema(t *testing.T) {
	t.Parallel()
	d := &fakeDialect{}
	s, err := base.RunIntrospect(context.Background(), nil, d, base.IntrospectMeta{TenantID: "t", SourceID: "s", AdapterID: "postgres"})
	if err != nil {
		t.Fatalf("RunIntrospect: %v", err)
	}
	if s.TenantID != "t" || s.SourceID != "s" || string(s.AdapterID) != "postgres" {
		t.Error("empty-schema meta not propagated")
	}
	if len(s.Objects) != 0 {
		t.Errorf("expected zero objects, got %d", len(s.Objects))
	}
}

func TestRelational_Introspect_PropagatesDialectError(t *testing.T) {
	t.Parallel()
	errBoom := errors.New("dialect-boom")
	d := &fakeDialect{err: errBoom}
	_, err := base.RunIntrospect(context.Background(), nil, d, base.IntrospectMeta{TenantID: "t", SourceID: "s"})
	if err == nil {
		t.Fatal("expected err from failing dialect")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if !errors.Is(err, errBoom) {
		t.Error("dialect cause not preserved on Unwrap")
	}
}

func TestRelational_Introspect_RejectsNilDialect(t *testing.T) {
	t.Parallel()
	_, err := base.RunIntrospect(context.Background(), nil, nil, base.IntrospectMeta{TenantID: "t", SourceID: "s"})
	if err == nil {
		t.Fatal("nil dialect did not produce err")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("err code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestRelational_Introspect_OrphanColumnsIgnored(t *testing.T) {
	t.Parallel()
	d := &fakeDialect{
		objects: []base.RawObject{
			{Schema: "public", Name: "users", Kind: "table"},
		},
		cols: []base.RawColumn{
			{Schema: "public", Object: "users", Name: "id", DataType: "int8"},
			{Schema: "public", Object: "ghost", Name: "id", DataType: "int8"},
		},
	}
	s, err := base.RunIntrospect(context.Background(), nil, d, base.IntrospectMeta{TenantID: "t", SourceID: "s"})
	if err != nil {
		t.Fatalf("RunIntrospect: %v", err)
	}
	if len(s.Objects) != 1 {
		t.Fatalf("want 1 object, got %d", len(s.Objects))
	}
	if got := len(s.Objects[0].Columns); got != 1 {
		t.Errorf("orphan column attached anyway: %d cols, want 1", got)
	}
}
