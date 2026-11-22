package result

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"sort"
)

// Wire-stable tag parsed by audit-chain consumers; renaming breaks the chain.
const hashPrefix = "sha256:"

type Hasher struct {
	perRow bool
}

// Per-row hashing is on if the constructor or PolicyMeta.PerRowHash asks.
func NewHasher(perRow bool) *Hasher {
	return &Hasher{perRow: perRow}
}

func (h *Hasher) Name() string { return StageNameHasher }

func (h *Hasher) Apply(ctx context.Context, in []Row, meta PolicyMeta) ([]Row, StageStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, StageStats{}, err
	}

	body := sha256.New()
	perRow := h.perRow || meta.PerRowHash
	var perRowHashes []string
	if perRow {
		perRowHashes = make([]string, 0, len(in))
	}

	for _, row := range in {
		rowBytes := encodeCanonicalRow(row)
		body.Write(rowBytes)
		if perRow {
			perRowHashes = append(perRowHashes, hashPrefix+sha256Hex(rowBytes))
		}
	}

	return in, StageStats{
		ContentSHA256: hashPrefix + hex.EncodeToString(body.Sum(nil)),
		PerRowHashes:  perRowHashes,
	}, nil
}

// Column order does not affect the hash; row order does.
func encodeCanonicalRow(row Row) []byte {
	cols := make([]Column, len(row.Columns))
	copy(cols, row.Columns)
	sort.Slice(cols, func(i, j int) bool { return cols[i].Name < cols[j].Name })

	buf := make([]byte, 0, 64+32*len(cols))
	buf = appendUint32(buf, uint32(len(cols)))
	for _, col := range cols {
		buf = appendString(buf, col.Name)
		buf = append(buf, byte(col.Kind))
		buf = appendColumnValue(buf, col)
	}
	return buf
}

func appendColumnValue(buf []byte, col Column) []byte {
	if col.Value.IsNull {
		return append(buf, 0)
	}
	buf = append(buf, 1)
	switch col.Kind {
	case KindString:
		return appendString(buf, col.Value.StringVal)
	case KindBytes:
		return appendString(buf, string(col.Value.BytesVal))
	case KindInt64:
		var x [8]byte
		binary.LittleEndian.PutUint64(x[:], uint64(col.Value.Int64Val))
		return append(buf, x[:]...)
	case KindFloat64:
		var x [8]byte
		binary.LittleEndian.PutUint64(x[:], math.Float64bits(col.Value.Float64Val))
		return append(buf, x[:]...)
	case KindBool:
		if col.Value.BoolVal {
			return append(buf, 1)
		}
		return append(buf, 0)
	case KindTime:
		var x [16]byte
		binary.LittleEndian.PutUint64(x[:], uint64(col.Value.TimeVal.Unix()))
		binary.LittleEndian.PutUint64(x[8:], uint64(col.Value.TimeVal.Nanosecond()))
		return append(buf, x[:]...)
	}
	return buf
}

func appendString(buf []byte, s string) []byte {
	buf = appendUint32(buf, uint32(len(s)))
	return append(buf, s...)
}

func appendUint32(buf []byte, n uint32) []byte {
	var x [4]byte
	binary.LittleEndian.PutUint32(x[:], n)
	return append(buf, x[:]...)
}

func sha256Hex(payload []byte) string {
	h := sha256.New()
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}
