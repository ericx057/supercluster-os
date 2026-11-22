package adaptertest

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// RunSandbox runs on WASM-hosted adapters only; a sandbox violation surfaces as
// INIT_ERROR or INTERNAL_ERROR.
func RunSandbox(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	t.Run("NoNetDial", func(t *testing.T) { testSandboxNoNetDial(t, factory) })
	t.Run("NoOsExec", func(t *testing.T) { testSandboxNoOsExec(t, factory) })
	t.Run("NoSyscall", func(t *testing.T) { testSandboxNoSyscall(t, factory) })
	t.Run("NoOsOpen", func(t *testing.T) { testSandboxNoOsOpen(t, factory) })
	t.Run("OnlyAllowedHostImports", func(t *testing.T) { testSandboxOnlyAllowedHostImports(t, factory) })
}

func testSandboxNoNetDial(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "sandbox-source",
	})
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.INIT_ERROR {
			t.Errorf("INIT_ERROR on Connect suggests sandbox violation (net.Dial): %v", err)
		}
		return
	}
	_ = a.Close(conn)
}

func testSandboxNoOsExec(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "exec-test-source",
	})
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.INIT_ERROR {
			t.Errorf("INIT_ERROR on Connect suggests sandbox violation (os/exec): %v", err)
		}
		return
	}
	_, err = a.Query(ctx, conn, defaultQuery("test-target"))
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.INTERNAL_ERROR {
			t.Logf("Query returned INTERNAL_ERROR (may be sandbox violation): %v", err)
		}
	}
	_ = a.Close(conn)
}

func testSandboxNoSyscall(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "syscall-test-source",
	})
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.INIT_ERROR {
			t.Errorf("INIT_ERROR on Connect suggests sandbox violation (syscall): %v", err)
		}
		return
	}
	_ = a.Close(conn)
}

func testSandboxNoOsOpen(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "fs-test-source",
	})
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.INIT_ERROR {
			t.Errorf("INIT_ERROR on Connect suggests sandbox violation (os.Open): %v", err)
		}
		return
	}
	_ = a.Close(conn)
}

func testSandboxOnlyAllowedHostImports(t *testing.T, factory func() core.Adapter) {
	t.Helper()
	a := factory()
	skipIfNotWASM(t, a)

	ctx := context.Background()
	conn, err := a.Connect(ctx, core.ConnectionConfig{
		AdapterID: a.ID(),
		Tenant:    "test-tenant",
		SourceID:  "import-test-source",
	})
	if err != nil {
		var ce *core.Error
		if errors.As(err, &ce) && ce.Code == core.INIT_ERROR {
			t.Errorf("INIT_ERROR suggests unresolved host import: %v", err)
		}
		return
	}
	_ = a.Close(conn)
}
