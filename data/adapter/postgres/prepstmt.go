package postgres

import (
	"crypto/sha256"
	"encoding/hex"
)

const prepStmtHashHexLen = 8

func PrepStmtName(sql string) string {
	sum := sha256.Sum256([]byte(sql))
	return "pg_" + hex.EncodeToString(sum[:])[:prepStmtHashHexLen]
}
