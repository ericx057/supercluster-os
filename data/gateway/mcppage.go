package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
)

// pageOverhead reserves room in the tool budget for the envelope, summary, lineage and cursor.
const pageOverhead = 32 << 10

// pageCursor binds a page offset to the content digest and the arguments it was issued for.
type pageCursor struct {
	Offset     int    `json:"o"`
	ContentSHA string `json:"s"`
	ArgsDigest string `json:"a"`
}

// cursorSHA is empty on a first page.
type pageReq struct {
	offset    int
	cursorSHA string
	digest    string
}

func encodeCursor(c pageCursor) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(s string) (pageCursor, bool) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return pageCursor{}, false
	}
	var c pageCursor
	if err := json.Unmarshal(b, &c); err != nil || c.Offset < 0 || c.ContentSHA == "" || c.ArgsDigest == "" {
		return pageCursor{}, false
	}
	return c, true
}

// Excludes the cursor; key order and whitespace do not matter.
func argsDigest(raw json.RawMessage) string {
	var args mcpQueryArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return ""
	}
	args.Cursor = ""
	b, _ := json.Marshal(args)
	var v any
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	_ = dec.Decode(&v)
	canon, _ := json.Marshal(v) // map keys marshal sorted, so predicate key order is normalized too
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:])
}

// The first row is always included; toolResult refuses it if it alone is too large.
func pageRecords(recs []FederatedRecord, offset int, kinds func(FederatedRecord) map[string]string) ([]FederatedRecord, int) {
	const rowSeparatorBytes = 1
	budget, used, end := mcpToolBudget-pageOverhead, 0, offset
	for end < len(recs) {
		row, _ := json.Marshal(typedRows(recs[end:end+1], kinds(recs[end]))[0])
		rowCost := len(row) + rowSeparatorBytes
		if end > offset && used+rowCost > budget {
			break
		}
		used += rowCost
		end++
	}
	if end >= len(recs) {
		return recs[offset:end], -1
	}
	return recs[offset:end], end
}
