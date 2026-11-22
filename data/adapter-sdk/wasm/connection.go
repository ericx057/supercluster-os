package wasm

import (
	"sync/atomic"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type wasmConnection struct {
	id     string
	closed atomic.Bool
}

var _ core.Connection = (*wasmConnection)(nil)

func (c *wasmConnection) ID() string {
	return c.id
}

func (c *wasmConnection) Close() error {
	c.closed.Store(true)
	return nil
}
