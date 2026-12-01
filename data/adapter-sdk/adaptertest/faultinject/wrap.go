package faultinject

import (
	"github.com/ericx057/supercluster-os/data/adapter/core"
	private "github.com/ericx057/supercluster-os/tests/data/fault-injection"
)

// Wrap panics on nil arguments. With an empty Harness the result behaves
// exactly like adapter.
func Wrap(adapter core.Adapter, h *Harness) core.Adapter {
	return private.Wrap(adapter, h)
}
