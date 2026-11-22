// Package conformance is the suite every core.Adapter runs to prove it meets the
// contract. Build a Suite whose Factory returns a fresh adapter per subtest and
// call Run from a _test.go file. It covers lifecycle, cancellation, error
// mapping, capability advertisement, redaction and sandbox compliance.
//
// NewNoopAdapter is an in-memory self-test adapter; never register it on a live
// dispatcher.
package conformance
