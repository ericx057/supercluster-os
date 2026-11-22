// Package example is a reference WASM adapter to copy and modify.
// ReferenceModule emits a static key/value module with pre-baked responses, SignReference
// signs it with Ed25519, and NewExampleAdapter loads it as a core.Adapter that passes the
// conformance suite. Every module byte is covered by the signature: a tampered module fails
// with SIGNATURE_REJECTED.
// To adapt it, replace ReferenceModule with a real WASM binary, update the responses in
// buildExampleResponses, and update the adapterID and adapterVersion constants.
package example
