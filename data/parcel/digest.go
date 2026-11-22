package parcel

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

const digestKeyInfo = "parcel-audit-digest"

// Keyed, not a bare sha256: the canonical bytes hold predicate operands in plaintext,
// and an unkeyed hash would let an audit reader confirm a guessed operand.
func (s *Sealer) Digest(p Parcel) (string, error) {
	canon, err := p.Canonical()
	if err != nil {
		return "", err
	}
	keyMAC := hmac.New(sha256.New, s.key)
	keyMAC.Write([]byte(digestKeyInfo))
	digestKey := keyMAC.Sum(nil)

	mac := hmac.New(sha256.New, digestKey)
	mac.Write(canon)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

const authDigestKeyInfo = "parcel-authorization-digest"

// AuthDigest identifies what a parcel authorizes, excluding who holds it, so all
// handoffs of one Issue share it. Exp is included, so a re-Issue is a new authorization.
func (s *Sealer) AuthDigest(p Parcel) (string, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	canon, err := p.authorizationCanonical()
	if err != nil {
		return "", err
	}
	keyMAC := hmac.New(sha256.New, s.key)
	keyMAC.Write([]byte(authDigestKeyInfo))
	authKey := keyMAC.Sum(nil)

	mac := hmac.New(sha256.New, authKey)
	mac.Write(canon)
	return hex.EncodeToString(mac.Sum(nil)), nil
}
