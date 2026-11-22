// Package adaptertest is the conformance suite for core.Adapter implementations:
//
//	func TestMyAdapterConformance(t *testing.T) {
//		adaptertest.Run(t, func() core.Adapter { return mypackage.New() })
//	}
//
// Checks for optional capabilities skip when the adapter does not advertise
// them; Sandbox and Budget checks run only on WASM-hosted adapters.
package adaptertest
