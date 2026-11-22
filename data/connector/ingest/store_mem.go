package ingest

import (
	"context"
	"fmt"
	"sync"
)

type memoryProjection struct {
	mu      sync.RWMutex
	rows    map[string]map[string]Record
	cursors map[string]string
}

func NewMemoryProjection() ProjectionStore {
	return &memoryProjection{rows: map[string]map[string]Record{}, cursors: map[string]string{}}
}

func (m *memoryProjection) Upsert(_ context.Context, table string, pk []string, recs []Record) error {
	if !validIdent(table) {
		return errBadIdent("table")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rows[table] == nil {
		m.rows[table] = map[string]Record{}
	}
	for _, r := range recs {
		var key string
		for _, k := range pk {
			key += toKey(r[k]) + "\x00"
		}
		m.rows[table][key] = r
	}
	return nil
}

func (m *memoryProjection) Cursor(_ context.Context, table string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cursors[table], nil
}

func (m *memoryProjection) SetCursor(_ context.Context, table, cursor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cursors[table] = cursor
	return nil
}

func (m *memoryProjection) Count(table string) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.rows[table])
}

func toKey(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprintf("%v", v)
}
