package salesforce

import (
	"context"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestNew_RequiresDeps(t *testing.T) {
	if _, err := New(WithObserver(noopObserver{}), WithSandbox(noopSandbox{}), WithTokenSource(staticTS("t"))); err == nil {
		t.Fatal("want error without driver")
	}
	if _, err := New(WithDriver(fakeSF{}), WithObserver(noopObserver{}), WithSandbox(noopSandbox{})); err == nil {
		t.Fatal("want error without token source")
	}
	if _, err := New(WithDriver(fakeSF{}), WithSandbox(noopSandbox{}), WithTokenSource(staticTS("t"))); err == nil {
		t.Fatal("want error without observer")
	}
	if _, err := New(WithDriver(fakeSF{}), WithObserver(noopObserver{}), WithTokenSource(staticTS("t"))); err == nil {
		t.Fatal("want error without sandbox")
	}
}

func TestIDAndVersion(t *testing.T) {
	a := mustNew(t)
	if a.ID() != "salesforce" {
		t.Fatalf("id=%q", a.ID())
	}
	if a.Version() == "" {
		t.Fatal("version empty")
	}
}

func TestCapabilities_ReadOnly(t *testing.T) {
	c := mustNew(t).Capabilities()
	if !c.SupportsStreaming {
		t.Fatal("want SupportsStreaming")
	}
	if c.SupportsTransactions || c.SupportsSubscriptions || c.SupportsSchemaWrite {
		t.Fatalf("write caps must be false: %+v", c)
	}
}

func TestWriteVerbsFeatureDisabled(t *testing.T) {
	a := mustNew(t)
	ctx := context.Background()
	if _, err := a.Mutate(ctx, nil, core.Mutation{}); errCode(err) != core.FEATURE_DISABLED {
		t.Fatalf("mutate code=%v", errCode(err))
	}
	if err := a.Transaction(ctx, nil, nil); errCode(err) != core.FEATURE_DISABLED {
		t.Fatalf("transaction code=%v", errCode(err))
	}
	if _, err := a.Subscribe(ctx, nil, core.Subscription{}); errCode(err) != core.FEATURE_DISABLED {
		t.Fatalf("subscribe code=%v", errCode(err))
	}
}
