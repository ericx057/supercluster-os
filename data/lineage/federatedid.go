package lineage

import (
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
)

const (
	federatedResultDomain = "supercluster/lineage/federated-result-id/v1\x00"
	federatedLegDomain    = "supercluster/lineage/federated-leg-id/v1\x00"
)

func FederatedResultID(tenant, mergedSHA string) (ResultID, error) {
	return deriveResultID(federatedResultDomain, tenant, mergedSHA)
}

func FederatedLegResultID(tenant, source, mergedSHA string) (ResultID, error) {
	return deriveResultID(federatedLegDomain, tenant, source, mergedSHA)
}

func deriveResultID(domain string, parts ...string) (ResultID, error) {
	var pre strings.Builder
	pre.WriteString(domain)
	for i, p := range parts {
		if strings.TrimSpace(p) == "" {
			return "", fmt.Errorf("lineage: federated result id: part %d is empty", i)
		}
		pre.WriteString(strconv.Itoa(len(p)))
		pre.WriteByte(':')
		pre.WriteString(p)
	}
	sum := sha256.Sum256([]byte(pre.String()))
	var b [uuidByteLen]byte
	copy(b[:], sum[:uuidByteLen])
	return ResultID(formatUUID(stampUUIDv4(b))), nil
}
