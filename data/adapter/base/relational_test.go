package base_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func newRelationalForTest(t *testing.T, drv base.RelationalDriver, opts ...base.RelationalOption) *base.RelationalAdapter {
	t.Helper()
	return newRelationalForTestWith(t, drv, &stubObserver{}, &stubSandbox{}, opts...)
}

func newRelationalForTestWith(t *testing.T, drv base.RelationalDriver, obs *stubObserver, sbx *stubSandbox, opts ...base.RelationalOption) *base.RelationalAdapter {
	t.Helper()
	box, err := base.NewBaseAdapter("relational-test",
		base.WithObserver(obs),
		base.WithSandbox(sbx),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	ra := base.NewRelationalAdapter(box, drv, opts...)
	if ra == nil {
		t.Fatal("NewRelationalAdapter returned nil")
	}
	return ra
}
