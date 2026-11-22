package lineage

import (
	"crypto/sha256"
	"fmt"
	"strings"
)

const parcelIDDomain = "supercluster/lineage/parcel-result-id/v1\x00"

func ResultIDFromDigest(digest string) (ResultID, error) {
	if strings.TrimSpace(digest) == "" {
		return "", fmt.Errorf("lineage: parcel digest is required to derive a ResultID")
	}
	sum := sha256.Sum256([]byte(parcelIDDomain + digest))
	var b [uuidByteLen]byte
	copy(b[:], sum[:uuidByteLen])
	return ResultID(formatUUID(stampUUIDv4(b))), nil
}
