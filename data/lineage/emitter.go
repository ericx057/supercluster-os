package lineage

import (
	"context"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

const TopicLineageLink = audit.TopicLineageLink

type PayloadEncoder interface {
	Encode(record LinkRecord) ([]byte, error)
}

type jsonPayloadEncoder struct{}

func (jsonPayloadEncoder) Encode(r LinkRecord) ([]byte, error) {
	return r.MarshalJSON()
}

type Envelope struct {
	Topic string

	Tenant string

	Payload []byte

	Timestamp time.Time
}

type ChainSink interface {
	Append(ctx context.Context, env Envelope) error
}

type Emitter struct {
	sink    ChainSink
	encoder PayloadEncoder
	nowFn   func() time.Time
}

type EmitterOption func(*Emitter)

func WithEncoder(enc PayloadEncoder) EmitterOption {
	return func(e *Emitter) {
		e.encoder = enc
	}
}

func WithClock(now func() time.Time) EmitterOption {
	return func(e *Emitter) {
		e.nowFn = now
	}
}

func NewEmitter(sink ChainSink, opts ...EmitterOption) *Emitter {
	e := &Emitter{
		sink:    sink,
		encoder: jsonPayloadEncoder{},
		nowFn:   time.Now,
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

func (e *Emitter) Emit(ctx context.Context, record LinkRecord) error {
	if record.Tenant == "" {
		return fmt.Errorf("emitter: tenant: empty: %w", ErrInvalidLinkField)
	}
	if record.LinkID == "" {
		return fmt.Errorf("emitter: link_id: empty: %w", ErrInvalidLinkField)
	}
	if record.MutationResultID == "" {
		return fmt.Errorf("emitter: mutation_result_id: empty: %w", ErrInvalidResultID)
	}
	if record.Timestamp.IsZero() {
		return fmt.Errorf("emitter: timestamp: zero: %w", ErrInvalidTimestamp)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	payload, err := e.encoder.Encode(record)
	if err != nil {
		return fmt.Errorf("emitter: encode payload: %w", err)
	}
	env := Envelope{
		Topic:     TopicLineageLink,
		Tenant:    record.Tenant,
		Payload:   payload,
		Timestamp: e.nowFn().UTC(),
	}
	if err := e.sink.Append(ctx, env); err != nil {
		return fmt.Errorf("emitter: append envelope: %w", err)
	}
	return nil
}
