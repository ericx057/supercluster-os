package ingest

import (
	"context"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/lineage"
)

type LinkEmitter interface {
	Emit(ctx context.Context, rec lineage.LinkRecord) error
}

type Ingestor struct {
	src   Source
	store ProjectionStore
	table string

	emit   LinkEmitter
	tenant string
	source string
	now    func() time.Time
}

type IngestorOption func(*Ingestor)

func WithLineage(emit LinkEmitter, tenant, source string) IngestorOption {
	return func(i *Ingestor) { i.emit, i.tenant, i.source = emit, tenant, source }
}

func WithClock(now func() time.Time) IngestorOption {
	return func(i *Ingestor) { i.now = now }
}

func NewIngestor(src Source, store ProjectionStore, table string, opts ...IngestorOption) *Ingestor {
	i := &Ingestor{src: src, store: store, table: table, now: time.Now}
	for _, opt := range opts {
		opt(i)
	}
	return i
}

// Sync advances the cursor only after a successful upsert, so a failed cycle re-pulls the same delta.
func (i *Ingestor) Sync(ctx context.Context) error {
	cursor, err := i.store.Cursor(ctx, i.table)
	if err != nil {
		return fmt.Errorf("ingest cursor: %w", err)
	}
	recs, next, err := i.src.Pull(ctx, cursor)
	if err != nil {
		return fmt.Errorf("ingest pull: %w", err)
	}
	if len(recs) > 0 {
		if err := i.store.Upsert(ctx, i.table, i.src.PrimaryKey(), recs); err != nil {
			return err
		}
	}
	if err := i.store.SetCursor(ctx, i.table, next); err != nil {
		return fmt.Errorf("ingest set cursor: %w", err)
	}
	if i.emit != nil && len(recs) > 0 {
		if err := i.emitLineage(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (i *Ingestor) emitLineage(ctx context.Context) error {
	linkID, err := lineage.NewResultID()
	if err != nil {
		return err
	}
	mutationResultID, err := lineage.NewResultID()
	if err != nil {
		return err
	}
	derivedFrom, err := lineage.NewResultID()
	if err != nil {
		return err
	}
	rec, err := lineage.BuildLinkRecord(lineage.LinkInput{
		LinkID:           string(linkID),
		Tenant:           i.tenant,
		MutationResultID: mutationResultID,
		DerivedFrom:      []lineage.ResultID{derivedFrom},
		Source:           i.source,
		Operation:        "UPSERT",
		Target:           i.table,
		Timestamp:        i.now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("ingest lineage build: %w", err)
	}
	return i.emit.Emit(ctx, rec)
}
