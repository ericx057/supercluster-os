package signature

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const SignatureSize = ed25519.SignatureSize

// Signature encodes as {"key_id": "<id>", "signature_b64": "<std base64>"}.
type Signature struct {
	KeyID KeyID  `json:"key_id"`
	Sig   []byte `json:"-"`
}

type signatureJSON struct {
	KeyID        string `json:"key_id"`
	SignatureB64 string `json:"signature_b64"`
}

func (s Signature) MarshalJSON() ([]byte, error) {
	wire := signatureJSON{
		KeyID:        string(s.KeyID),
		SignatureB64: base64.StdEncoding.EncodeToString(s.Sig),
	}
	return json.Marshal(wire)
}

func (s *Signature) UnmarshalJSON(data []byte) error {
	var wire signatureJSON
	if err := json.Unmarshal(data, &wire); err != nil {
		return core.Wrap(core.SIGNATURE_REJECTED, err)
	}
	if wire.KeyID == "" {
		return core.New(core.SIGNATURE_REJECTED, "missing key_id")
	}
	if wire.SignatureB64 == "" {
		return core.New(core.SIGNATURE_REJECTED, "missing signature_b64")
	}
	decoded, err := base64.StdEncoding.DecodeString(wire.SignatureB64)
	if err != nil {
		return core.Wrap(core.SIGNATURE_REJECTED, err)
	}
	s.KeyID = KeyID(wire.KeyID)
	s.Sig = decoded
	return nil
}

// Verify rejects with SIGNATURE_REJECTED and a static message that never contains key or module bytes.
func Verify(pub ed25519.PublicKey, module []byte, sig Signature) error {
	if len(pub) != ed25519.PublicKeySize {
		return core.New(core.SIGNATURE_REJECTED, "malformed public key size")
	}
	if len(module) == 0 {
		return core.New(core.SIGNATURE_REJECTED, "empty module")
	}
	if len(sig.Sig) != SignatureSize {
		return core.New(core.SIGNATURE_REJECTED, "malformed signature size")
	}
	if !ed25519.Verify(pub, module, sig.Sig) {
		return core.New(core.SIGNATURE_REJECTED, "signature mismatch")
	}
	return nil
}
