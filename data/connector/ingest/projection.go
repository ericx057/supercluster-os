// Package ingest materialises a SaaS source into a Postgres projection table:
// pull, idempotent upsert, advance a cursor, emit lineage.
package ingest

import (
	"context"
	"regexp"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Record map[string]any

type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) error
	QueryRowContext(ctx context.Context, query string, args ...any) RowScanner
}

type RowScanner interface {
	Scan(dest ...any) error
}

type ProjectionStore interface {
	Upsert(ctx context.Context, table string, pk []string, recs []Record) error
	Cursor(ctx context.Context, table string) (string, error)
	SetCursor(ctx context.Context, table, cursor string) error
}

// Identifiers are concatenated into SQL and must match identRE; values are always bound.
var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func validIdent(s string) bool { return identRE.MatchString(s) }

func errBadIdent(kind string) error {
	return core.New(core.INVALID_QUERY, "ingest_bad_"+kind+"_identifier")
}
