package example

import (
	"context"
	"crypto/ed25519"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/wasm"
)

type SignedReference struct {
	Module []byte

	Signature signature.Signature
}

// SignReference: keyID must be registered in the KeyRing passed to NewExampleAdapter.
func SignReference(keyID signature.KeyID, priv ed25519.PrivateKey) SignedReference {
	module := ReferenceModule()
	rawSig := ed25519.Sign(priv, module)
	return SignedReference{
		Module: module,
		Signature: signature.Signature{
			KeyID: keyID,
			Sig:   rawSig,
		},
	}
}

// NewExampleAdapter returns SIGNATURE_REJECTED if the signature check fails and INIT_ERROR
// if compilation or metadata bootstrap fails. The caller owns rt.
func NewExampleAdapter(ctx context.Context, rt *runtime.Runtime, kr *signature.KeyRing, signed SignedReference) (*wasm.WasmAdapter, error) {
	return wasm.NewAdapter(ctx, wasm.AdapterOptions{
		Runtime:   rt,
		KeyRing:   kr,
		Module:    signed.Module,
		Signature: signed.Signature,
	})
}
