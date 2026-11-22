package snowflake

import (
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"

	"github.com/youmark/pkcs8"
)

// Only PKCS8 RSA is accepted by Snowflake key-pair auth. An unencrypted key given a passphrase is refused:
// the operator expected it to be protected.
func parseRSAPrivateKey(pemBytes []byte, passphrase string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, errors.New("snowflake: private key is not PEM encoded")
	}
	switch block.Type {
	case "ENCRYPTED PRIVATE KEY":
		if passphrase == "" {
			return nil, errors.New("snowflake: private key is encrypted and no passphrase source is configured")
		}
		key, err := pkcs8.ParsePKCS8PrivateKeyRSA(block.Bytes, []byte(passphrase))
		if err != nil {
			return nil, fmt.Errorf("snowflake: decrypt private key: %w", err)
		}
		return key, nil
	case "PRIVATE KEY":
		if passphrase != "" {
			return nil, errors.New("snowflake: passphrase source set but the private key is not encrypted")
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("snowflake: parse private key: %w", err)
		}
		key, ok := parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("snowflake: private key is %T, want RSA", parsed)
		}
		return key, nil
	default:
		return nil, fmt.Errorf("snowflake: private key PEM block %q, want PKCS8 (PRIVATE KEY or ENCRYPTED PRIVATE KEY)", block.Type)
	}
}
