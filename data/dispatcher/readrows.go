package dispatcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	asciiUnitSeparator   = "\x1f"
	asciiRecordSeparator = 0x1e
)

type GovernedRow struct {
	Columns []string
	Values  []any
}

func (d *Dispatcher) ReadRows(ctx context.Context, req Request, maxRows int) ([]GovernedRow, core.Result, error) {
	if req.Op != OpQuery {
		return nil, core.Result{}, core.New(core.INVALID_QUERY, "readrows_requires_query")
	}
	if maxRows <= 0 {
		return nil, core.Result{}, core.New(core.INVALID_QUERY, "readrows_maxrows_required")
	}
	if err := d.preflight(ctx, req); err != nil {
		return nil, core.Result{}, err
	}
	src, intent, intentEvent, err := d.openIntent(ctx, req)
	if err != nil {
		return nil, core.Result{}, err
	}
	defer func() {
		if src.Connection != nil {
			_ = src.Connection.Close()
		}
	}()

	start := d.clock()
	rows, result, streamErr := d.streamRows(ctx, src, req, maxRows)
	latency := d.clock().Sub(start)
	if streamErr != nil {
		d.emitResult(ctx, req, intentEvent, src.Adapter, core.Result{}, streamErr, latency)
		_ = d.outbox.Mark(ctx, intent.IntentID, StatusFailed)
		return nil, core.Result{}, streamErr
	}
	_ = d.outbox.Mark(ctx, intent.IntentID, StatusActed)
	d.emitResult(ctx, req, intentEvent, src.Adapter, result, nil, latency)
	_ = d.outbox.Mark(ctx, intent.IntentID, StatusResulted)
	return rows, result, nil
}

func (d *Dispatcher) streamRows(ctx context.Context, src ResolvedSource, req Request, maxRows int) ([]GovernedRow, core.Result, error) {
	stream, err := src.Adapter.Stream(ctx, src.Connection, *req.Query)
	if err != nil {
		return nil, core.Result{}, asCoreError(err, core.INTERNAL_ERROR)
	}
	defer func() { _ = stream.Close() }()
	reader, ok := stream.(core.RowReader)
	if !ok {
		return nil, core.Result{}, core.New(core.FEATURE_DISABLED, "adapter_no_rowreader")
	}

	var (
		out         []GovernedRow
		cols        []string
		contentHash = sha256.New()
	)
	for stream.Next(ctx) {
		if len(out) >= maxRows {
			return nil, core.Result{}, core.New(core.RESULT_TOO_LARGE, "readrows_exceeds_max")
		}
		if cols == nil {
			cols = append([]string(nil), reader.Columns()...)
		}
		vals := append([]any(nil), reader.Row()...)
		out = append(out, GovernedRow{Columns: append([]string(nil), cols...), Values: vals})
		hashRow(contentHash, vals)
	}
	if err := stream.Err(); err != nil {
		return nil, core.Result{}, asCoreError(err, core.INTERNAL_ERROR)
	}
	result := core.Result{
		RowCount:      int64(len(out)),
		ContentSHA256: hex.EncodeToString(contentHash.Sum(nil)),
	}
	return out, result, nil
}

func hashRow(h interface{ Write([]byte) (int, error) }, vals []any) {
	for _, v := range vals {
		_, _ = fmt.Fprintf(h, "%v%s", v, asciiUnitSeparator)
	}
	_, _ = h.Write([]byte{asciiRecordSeparator})
}
