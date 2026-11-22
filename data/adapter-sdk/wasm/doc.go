// Package wasm provides WasmAdapter, a core.Adapter backed by a signed,
// sandboxed WASM module. Calls run on a pool of instances; an instance that
// traps is discarded and replaced.
package wasm
