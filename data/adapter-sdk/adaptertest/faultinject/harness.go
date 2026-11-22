package faultinject

import (
	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

// Harness is safe for concurrent use; the zero value is not valid. Injectors at
// one seam fire in FIFO order, each until its Times budget is spent.
type Harness = private.Harness

var NewHarness = private.NewHarness
