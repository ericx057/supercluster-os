package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"time"
)

// RowReader is optional: type-assert a ResultStream to it. Columns is valid after the first
// Next and stable; Row's slice is valid only until the next Next.
type RowReader interface {
	Columns() []string
	Row() []any
}

// MapRow implements RowReader over map-shaped records. The first Set fixes the columns: Projection
// (deduped, in order) when given, else that record's sorted keys. Later extra keys are dropped, missing ones read nil.
type MapRow struct {
	Projection []string
	cols       []string
	row        []any
}

func (m *MapRow) Set(rec map[string]any) {
	if m.cols == nil {
		m.cols = []string{}
		for _, f := range m.Projection {
			if f != "" && !slices.Contains(m.cols, f) {
				m.cols = append(m.cols, f)
			}
		}
		if len(m.cols) == 0 {
			m.cols = append(m.cols, slices.Sorted(maps.Keys(rec))...)
		}
	}
	row := make([]any, len(m.cols))
	for i, c := range m.cols {
		row[i] = RowValue(rec[c])
	}
	m.row = row
}

func (m *MapRow) Columns() []string { return m.cols }

func (m *MapRow) Row() []any { return m.row }

// JSONRecord decodes one JSON record (numbers as json.Number). A non-object, or invalid JSON as trimmed
// text, becomes the single column "value".
func JSONRecord(raw []byte) map[string]any {
	raw = bytes.TrimSpace(raw)
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil || dec.More() {
		return map[string]any{"value": string(raw)}
	}
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return map[string]any{"value": v}
}

// RowValue maps a decoded value onto the scalars the result pipeline types: string, int64, float64, bool,
// []byte, time.Time (UTC), nil; maps, slices and arrays become canonical JSON text, anything else its fmt form.
func RowValue(v any) any {
	switch t := v.(type) {
	case nil, string, int64, float64, bool, []byte:
		return t
	case int:
		return int64(t)
	case int32:
		return int64(t)
	case uint32:
		return int64(t)
	case uint64:
		if t <= math.MaxInt64 {
			return int64(t)
		}
		return strconv.FormatUint(t, 10)
	case float32:
		return float64(t)
	case json.Number:
		if n, err := t.Int64(); err == nil {
			return n
		}
		if f, err := t.Float64(); err == nil {
			return f
		}
		return t.String()
	case time.Time:
		return t.UTC()
	case interface{ Hex() string }: // bson ObjectID
		return t.Hex()
	case interface{ Time() time.Time }: // bson DateTime
		return t.Time().UTC()
	}
	if k := reflect.ValueOf(v).Kind(); k == reflect.Map || k == reflect.Slice || k == reflect.Array {
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
	}
	return fmt.Sprint(v)
}
