package lineage

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

func HashRow(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func HashRowReader(r io.Reader) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return "", fmt.Errorf("hash_row: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
