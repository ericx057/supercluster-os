package wasm

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
)

type ExportedInstancePool = instancePool

func NewExportedPool(ctx context.Context, rt *runtime.Runtime, code *runtime.CompiledModule, size int) (*instancePool, error) {
	return newInstancePool(ctx, rt, code, size)
}

func SetCloseInvokeTimeoutForTest(d time.Duration) (restore func()) {
	prev := closeInvokeTimeout
	closeInvokeTimeout = d
	return func() { closeInvokeTimeout = prev }
}

func CloseInvokeTimeoutForTest() time.Duration {
	return closeInvokeTimeout
}
