package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
)

type postgresProjection struct{ db Execer }

// The projection tables and ingest_cursors(table_name, cursor) are created by migration.
func NewPostgresProjection(db Execer) ProjectionStore { return &postgresProjection{db: db} }

const setCursorSQL = `INSERT INTO ingest_cursors (table_name, cursor) VALUES ($1,$2)` +
	` ON CONFLICT (table_name) DO UPDATE SET cursor=EXCLUDED.cursor`

const getCursorSQL = `SELECT cursor FROM ingest_cursors WHERE table_name=$1`

func (s *postgresProjection) Cursor(ctx context.Context, table string) (string, error) {
	if !validIdent(table) {
		return "", errBadIdent("table")
	}
	var cur string
	err := s.db.QueryRowContext(ctx, getCursorSQL, table).Scan(&cur)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return cur, nil
}

func (s *postgresProjection) SetCursor(ctx context.Context, table, cursor string) error {
	if !validIdent(table) {
		return errBadIdent("table")
	}
	return s.db.ExecContext(ctx, setCursorSQL, table, cursor)
}

func (s *postgresProjection) Upsert(ctx context.Context, table string, pk []string, recs []Record) error {
	if !validIdent(table) {
		return errBadIdent("table")
	}
	for _, k := range pk {
		if !validIdent(k) {
			return errBadIdent("pk")
		}
	}
	if len(recs) == 0 {
		return nil
	}
	cols := unionCols(recs)
	for _, c := range cols {
		if !validIdent(c) {
			return errBadIdent("column")
		}
	}
	stmt := buildUpsertSQL(table, cols, pk)
	for _, r := range recs {
		args := make([]any, len(cols))
		for i, c := range cols {
			args[i] = r[c]
		}
		if err := s.db.ExecContext(ctx, stmt, args...); err != nil {
			return fmt.Errorf("ingest upsert %s: %w", table, err)
		}
	}
	return nil
}

func unionCols(recs []Record) []string {
	set := map[string]struct{}{}
	for _, r := range recs {
		for c := range r {
			set[c] = struct{}{}
		}
	}
	cols := make([]string, 0, len(set))
	for c := range set {
		cols = append(cols, c)
	}
	sort.Strings(cols)
	return cols
}

func buildUpsertSQL(table string, cols, pk []string) string {
	placeholders := make([]string, len(cols))
	assignments := make([]string, 0, len(cols))
	for i, c := range cols {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		assignments = append(assignments, c+"=EXCLUDED."+c)
	}
	return "INSERT INTO " + table + " (" + strings.Join(cols, ",") + ") VALUES (" +
		strings.Join(placeholders, ",") + ") ON CONFLICT (" + strings.Join(pk, ",") +
		") DO UPDATE SET " + strings.Join(assignments, ",")
}
