package auditexport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

// Source identifies each record by its persistent storage key, independent
// of where a timestamp index currently places it.
type Source interface {
	EachRecord(ctx context.Context, tenant string, fn func(string, audit.Envelope) bool) error
}

// PositionedSource is an append-only Source (file, memory) whose records keep
// their position. Dynamo is not one: a late write can land behind any cursor.
type PositionedSource interface {
	Source
	EachRecordFrom(ctx context.Context, tenant string, from int, fn func(string, audit.Envelope) bool) error
	CountFrom(ctx context.Context, tenant string, from int) (int, error)
}

// Claimer is a cross-replica lease: one holder per key.
type Claimer interface {
	TryClaim(tenant, key string) (release func(), claimed bool)
}

type Putter interface {
	Put(ctx context.Context, s Sink, key string, body []byte) error
}

// Delivery is at least once: the cursor moves only after the object is written.
type Exporter struct {
	Store  *Store
	Source Source
	Claims Claimer
	Put    Putter
	// "" exports every tenant's sinks.
	Tenant  string
	Batch   int
	Retries int
	Backoff time.Duration
	Now     func() time.Time
	Log     *slog.Logger

	batches *prometheus.CounterVec
	records prometheus.Counter
	lag     *prometheus.GaugeVec
}

const (
	defaultBatchRecords = 1000
	defaultPutRetries   = 3
	maxBatchBodyBytes   = 512 * 1024
)

func NewExporter(store *Store, claims Claimer, put Putter, tenant string) *Exporter {
	return &Exporter{
		Store: store, Claims: claims, Put: put, Tenant: tenant,
		Batch: defaultBatchRecords, Retries: defaultPutRetries, Backoff: time.Second,
		Now: func() time.Time { return time.Now().UTC() },
		Log: slog.Default(),
		batches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_audit_export_batches_total",
			Help: "Audit export batch attempts by result (ok, error).",
		}, []string{"result"}),
		records: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "gateway_audit_export_records_total",
			Help: "Audit records written to customer buckets, re-sends included.",
		}),
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gateway_audit_export_lag_records",
			Help: "Records in the chain not yet exported, per sink, as of this replica's last pass.",
		}, []string{"tenant", "sink"}),
	}
}

func (e *Exporter) Collectors() []prometheus.Collector {
	return []prometheus.Collector{e.batches, e.records, e.lag}
}

func (e *Exporter) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		e.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// A sink leased by another replica is skipped.
func (e *Exporter) Tick(ctx context.Context) {
	sinks, err := e.Store.Sinks(ctx, e.Tenant)
	if err != nil {
		e.Log.Warn("auditexport: cannot list sinks; nothing exported this pass", "err", err)
		return
	}
	for _, s := range sinks {
		release, ok := e.Claims.TryClaim(s.Tenant, "audit-export/"+s.ID)
		if !ok {
			continue
		}
		for ctx.Err() == nil {
			sent, err := e.exportOnce(ctx, s)
			if err != nil || sent < e.Batch {
				break
			}
		}
		release()
	}
}

type line struct {
	RecordID       string    `json:"record_id"`
	Seq            int64     `json:"seq"`
	Tenant         string    `json:"tenant"`
	Topic          string    `json:"topic"`
	At             time.Time `json:"at"`
	AgentID        string    `json:"agent_id,omitempty"`
	ParentWorkflow string    `json:"parent_workflow,omitempty"`
	ParentAgentID  string    `json:"parent_agent_id,omitempty"`
	RootAgentID    string    `json:"root_agent_id,omitempty"`
	OwnerUserID    string    `json:"owner_user_id,omitempty"`
	Payload        string    `json:"payload"`
}

func (e *Exporter) exportOnce(ctx context.Context, s Sink) (int, error) {
	st, rev, err := e.Store.State(ctx, s.Tenant, s.ID)
	if err != nil {
		e.Log.Warn("auditexport: cannot read cursor", "tenant", s.Tenant, "sink", s.ID, "err", err)
		return 0, err
	}
	if st.CursorVersion == 0 {
		// Old ordinals cannot be mapped back to identities. Replay history;
		// never reuse sequences already emitted by an older exporter.
		st.CursorVersion, st.LegacyExported = 1, st.Exported
	}
	pending, pendingRev, err := e.Store.pending(ctx, s)
	if err != nil {
		return 0, err
	}
	if pending == nil {
		var batch pendingBatch
		var prefix int64
		batch, prefix, err = e.read(ctx, s, st)
		st.Total = batch.Total
		if err == nil {
			st.DeliveredPrefix = prefix
		}
		if err == nil && len(batch.IDs) > 0 {
			batch, pendingRev, err = e.Store.reserve(ctx, s, batch, rev)
			if err == nil {
				pending = &batch
			}
		}
	}
	sent := 0
	if err == nil {
		if pending != nil {
			st.Total = pending.Total
			err = e.putWithRetry(ctx, s, ObjectKey(s, pending.First, pending.Last), pending.Body)
			if err == nil {
				sent = len(pending.IDs)
				st.Exported, st.LastExportAt = pending.Last+1, e.Now()
			}
		}
	}
	if err != nil {
		e.batches.WithLabelValues("error").Inc()
		e.Log.Error("auditexport: batch not delivered; the cursor stays and it is re-sent next pass",
			"tenant", s.Tenant, "sink", s.ID, "from_seq", st.Exported, "err", err)
		st.LastError, st.LastErrorAt = err.Error(), e.Now()
	} else if sent > 0 {
		e.batches.WithLabelValues("ok").Inc()
		e.records.Add(float64(sent))
	}
	st.CheckedAt = e.Now()
	e.lag.WithLabelValues(s.Tenant, s.ID).Set(float64(max(st.Total-st.Exported, 0)))

	var saved bool
	var saveErr error
	if sent > 0 {
		saved, saveErr = e.Store.complete(ctx, s, st, rev, pendingRev, *pending)
	} else {
		saved, saveErr = e.Store.SaveState(ctx, s, st, rev)
	}
	if saveErr == nil && !saved {
		saveErr = errors.New("cursor moved or sink deleted since it was read")
	}
	if saveErr != nil {
		// The object may be written without its cursor, so it is re-sent with the same seqs.
		e.Log.Warn("auditexport: cursor not saved; the batch will be re-sent",
			"tenant", s.Tenant, "sink", s.ID, "err", saveErr)
		return 0, saveErr
	}
	return sent, err
}

// Neither timestamp nor index ordinal is a safe watermark under out-of-order writes;
// only a PositionedSource skips its delivered prefix.
func (e *Exporter) read(ctx context.Context, sk Sink, st State) (p pendingBatch, prefix int64, err error) {
	seen, err := e.Store.delivered(ctx, sk)
	if err != nil {
		return pendingBatch{}, 0, err
	}
	positionedSrc, positioned := e.Source.(PositionedSource)
	if positioned {
		prefix = st.DeliveredPrefix
	}
	p = pendingBatch{First: st.Exported, Last: st.Exported - 1, Total: st.LegacyExported + prefix}
	var buf bytes.Buffer
	var encErr error
	batchFull, inPrefix, stopped := false, true, false
	visit := func(id string, env audit.Envelope) bool {
		if id == "" || env.Tenant != sk.Tenant {
			encErr = errors.New("auditexport: record missing ID or belongs to another tenant")
			return false
		}
		p.Total++
		// Checked before this pass adds its batch to seen: only delivered records count.
		if inPrefix = inPrefix && seen[id]; inPrefix {
			prefix++
		}
		full := len(p.IDs) >= e.Batch || batchFull
		if positioned && full {
			stopped = true
			return false
		}
		if seen[id] || full {
			return true
		}
		encoded, merr := json.Marshal(line{
			RecordID: id, Seq: p.First + int64(len(p.IDs)), Tenant: env.Tenant, Topic: env.Topic, At: env.Timestamp,
			AgentID: env.AgentID, ParentWorkflow: env.ParentWorkflow, Payload: string(env.Payload),
			ParentAgentID: env.ParentAgentID, RootAgentID: env.RootAgentID, OwnerUserID: env.OwnerUserID,
		})
		if merr != nil {
			encErr = merr
			return false
		}
		// Flush earlier records before an oversized one rather than discarding their batch.
		if buf.Len() > 0 && buf.Len()+len(encoded)+1 > maxBatchBodyBytes {
			batchFull = true
			return true
		}
		buf.Write(encoded)
		buf.WriteByte('\n')
		p.IDs = append(p.IDs, id)
		p.Last++
		seen[id] = true
		return true
	}
	if positioned {
		err = positionedSrc.EachRecordFrom(ctx, sk.Tenant, int(st.DeliveredPrefix), visit)
	} else {
		err = e.Source.EachRecord(ctx, sk.Tenant, visit)
	}
	if err == nil {
		err = encErr
	}
	if err == nil && stopped {
		// The read stopped short of the head; count the unvisited tail so lag is exact.
		var rest int
		rest, err = positionedSrc.CountFrom(ctx, sk.Tenant, int(p.Total-st.LegacyExported))
		p.Total += int64(rest)
	}
	if err != nil {
		return pendingBatch{}, 0, fmt.Errorf("auditexport: read chain: %w", err)
	}
	p.Body = buf.Bytes()
	return p, prefix, nil
}

func (e *Exporter) putWithRetry(ctx context.Context, s Sink, key string, body []byte) error {
	var err error
	for attempt := 0; attempt <= e.Retries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(e.Backoff << (attempt - 1)):
			}
		}
		if err = e.Put.Put(ctx, s, key, body); err == nil {
			return nil
		}
		e.Log.Warn("auditexport: put failed", "tenant", s.Tenant, "sink", s.ID, "key", key, "attempt", attempt+1, "err", err)
	}
	return err
}
