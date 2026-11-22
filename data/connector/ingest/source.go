package ingest

import "context"

// Pull must be idempotent: re-pulling a cursor yields the same records, never new duplicates.
type Source interface {
	Pull(ctx context.Context, cursor string) (recs []Record, next string, err error)
	PrimaryKey() []string
}
