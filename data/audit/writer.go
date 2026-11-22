package audit

import (
	"context"
	"encoding/json"
	"os"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/deployenv"
)

type Writer interface {
	WriteIntent(ctx context.Context, e DataIntentEvent) error
	WriteResult(ctx context.Context, e DataResultEvent) error
	WriteDenied(ctx context.Context, e DataDeniedEvent) error
}

type CleanApplyWriter interface {
	WriteCleanApply(ctx context.Context, e CleanApplyEvent) error
}

type JobAuditWriter interface {
	WriteCleanJobAnchor(ctx context.Context, e CleanJobAnchorEvent) error
	WriteCleanJobSeal(ctx context.Context, e CleanJobSealEvent) error
}

type SourceWriter interface {
	WriteSourceRegistered(ctx context.Context, e SourceRegisteredEvent) error
	WriteSourceUpdated(ctx context.Context, e SourceUpdatedEvent) error
	WriteSourceRemoved(ctx context.Context, e SourceRemovedEvent) error
}

type chainWriter struct {
	sink    ChainSink
	scanner ContentScanner
	enc     Encryptor
	skew    *SkewGate
	signer  EnvelopeSigner
}

type WriterOption func(*chainWriter)

func WithSkewGate(g *SkewGate) WriterOption {
	return func(w *chainWriter) { w.skew = g }
}

func WithSigner(s EnvelopeSigner) WriterOption {
	return func(w *chainWriter) { w.signer = s }
}

func NewChainWriter(sink ChainSink, scanner ContentScanner, enc Encryptor, opts ...WriterOption) Writer {
	if sink == nil {
		panic("audit: NewChainWriter requires non-nil ChainSink")
	}
	if scanner == nil {
		panic("audit: NewChainWriter requires non-nil ContentScanner")
	}
	if enc == nil {
		panic("audit: NewChainWriter requires non-nil Encryptor")
	}
	if enc.IsNoop() && deployenv.IsProduction(os.Getenv("SUPERCLUSTER_ENV")) {
		panic("audit: noop Encryptor is forbidden when SUPERCLUSTER_ENV=production")
	}
	w := &chainWriter{sink: sink, scanner: scanner, enc: enc}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

func (w *chainWriter) WriteIntent(ctx context.Context, e DataIntentEvent) error {
	return w.emit(ctx, TopicDataIntent, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteResult(ctx context.Context, e DataResultEvent) error {
	return w.emit(ctx, TopicDataResult, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteDenied(ctx context.Context, e DataDeniedEvent) error {
	return w.emit(ctx, TopicDataDenied, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteCleanApply(ctx context.Context, e CleanApplyEvent) error {
	return w.emit(ctx, TopicCleanApply, e.TenantID, e.Timestamp, e)
}

var _ JobAuditWriter = (*chainWriter)(nil)

func (w *chainWriter) WriteCleanJobAnchor(ctx context.Context, e CleanJobAnchorEvent) error {
	return w.emit(ctx, TopicCleanJobAnchor, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteCleanJobSeal(ctx context.Context, e CleanJobSealEvent) error {
	return w.emit(ctx, TopicCleanJobSeal, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteSourceRegistered(ctx context.Context, e SourceRegisteredEvent) error {
	return w.emit(ctx, TopicSourceRegistered, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteSourceUpdated(ctx context.Context, e SourceUpdatedEvent) error {
	return w.emit(ctx, TopicSourceUpdated, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) WriteSourceRemoved(ctx context.Context, e SourceRemovedEvent) error {
	return w.emit(ctx, TopicSourceRemoved, e.TenantID, e.Timestamp, e)
}

func (w *chainWriter) emit(
	ctx context.Context,
	topic, tenant string,
	ts time.Time,
	event any,
) error {
	if w.skew != nil {
		if err := w.skew.CheckAuditWritePermitted(); err != nil {
			return err
		}
	}
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return core.Wrap(core.INTERNAL_ERROR, err, core.Field{Key: "stage", Value: "marshal"})
	}
	if err := w.scanner.Scan(eventJSON); err != nil {
		return err
	}
	ciphertext, wrapped, err := w.enc.EncryptEvent(ctx, tenant, eventJSON)
	if err != nil {
		return core.Wrap(core.INTERNAL_ERROR, err, core.Field{Key: "stage", Value: "encrypt"})
	}
	env := Envelope{
		Topic:      topic,
		Tenant:     tenant,
		Payload:    ciphertext,
		WrappedDEK: wrapped,
		Timestamp:  ts,
	}
	if w.signer != nil {
		mac, err := w.signer.Sign(env)
		if err != nil {
			return core.Wrap(core.INTERNAL_ERROR, err, core.Field{Key: "stage", Value: "sign"})
		}
		env.MAC = mac
	}
	if err := w.sink.Append(ctx, env); err != nil {
		return core.Wrap(core.INTERNAL_ERROR, err, core.Field{Key: "stage", Value: "append"})
	}
	return nil
}
