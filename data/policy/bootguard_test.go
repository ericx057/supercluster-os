package policy

import (
	"context"
	"testing"
	"time"
)

func TestAssertActiveBundles_EmptyServiceRefuses(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := AssertActiveBundles(svc, "acme"); err == nil {
		t.Fatal("a Service with no active bundles must refuse (fail-closed: it can only ever deny)")
	}
}

func TestAssertActiveBundles_ActiveBundlePasses(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if err := svc.ActivateDerivedPolicy(context.Background(), "acme", "some_role", "v1", Policy{SchemaVersion: SupportedSchemaVersion}); err != nil {
		t.Fatalf("ActivateDerivedPolicy: %v", err)
	}
	if err := AssertActiveBundles(svc, "acme"); err != nil {
		t.Fatalf("a Service with an active bundle must pass: %v", err)
	}
}

func TestWaitForActiveBundles_RefusesAfterDeadline(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	start := time.Now()
	if err := WaitForActiveBundles(svc, "acme", 50*time.Millisecond, 10*time.Millisecond); err == nil {
		t.Fatal("must refuse when no bundle ever activates")
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("refused before the deadline elapsed (%v)", elapsed)
	}
}

func TestWaitForActiveBundles_SucceedsOnceActivated(t *testing.T) {
	svc, err := NewService(WithServiceKeyRegistry(NewInMemoryKeyRegistry()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = svc.ActivateDerivedPolicy(context.Background(), "acme", "some_role", "v1", Policy{SchemaVersion: SupportedSchemaVersion})
	}()
	if err := WaitForActiveBundles(svc, "acme", 2*time.Second, 5*time.Millisecond); err != nil {
		t.Fatalf("must succeed once a bundle activates within the deadline: %v", err)
	}
}

func TestAssertActiveBundles_NilServiceFailsClosed(t *testing.T) {
	err := AssertActiveBundles(nil, "acme")
	if err == nil {
		t.Fatal("a nil policy Service must fail closed, not pass the boot guard")
	}
}

func TestWaitForActiveBundles_NilServiceFailsClosedImmediately(t *testing.T) {
	if err := WaitForActiveBundles(nil, "acme", 50*time.Millisecond, 10*time.Millisecond); err == nil {
		t.Fatal("a nil policy Service must fail closed")
	}
}
