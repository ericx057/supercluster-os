package grpc

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const timestampMessageName protoreflect.FullName = "google.protobuf.Timestamp"

func (a *GrpcAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	gc, err := castConnection(conn)
	if err != nil {
		return nil, err
	}
	if gc.closed.Load() {
		return nil, core.New(core.INVALID_QUERY, "grpc_stream_connection_closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	directives, gateErr := a.readDirectives(ctx, policy.VerbRead, q.Target)
	if gateErr != nil {
		return nil, gateErr
	}
	if !gc.cfg.EnableStreaming {
		return nil, core.New(core.FEATURE_DISABLED, "grpc_stream_disabled")
	}
	op, err := gc.operations.Resolve(q.Target)
	if err != nil {
		return nil, err
	}
	if op.Spec.Kind != OperationQuery {
		return nil, core.New(core.INVALID_QUERY, "grpc_stream_wrong_kind: "+q.Target)
	}
	req, err := a.Messages().Build(op.Input, parametersToMap(q.Parameters))
	if err != nil {
		return nil, err
	}
	md := a.outgoingMetadata(ctx, gc.cfg, "")
	s, err := gc.driver.NewStream(ctx, op.Spec.Method, req, md)
	if err != nil {
		return nil, MapStatus(err)
	}
	planeStrips := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: q.Target})
	return base.GovernRows(newStreamResult(s, op.Output), directives.RowFilter, directives.RedactColumns, planeStrips...)
}

func newStreamResult(s Stream, output protoreflect.MessageDescriptor) *streamResult {
	fields := output.Fields()
	cols := make([]string, fields.Len())
	for i := range cols {
		cols[i] = string(fields.Get(i).Name())
	}
	return &streamResult{stream: s, output: output, MapRow: core.MapRow{Projection: cols}}
}

// Mutex-guarded so Close can race Next without seeing a half-updated err or closed flag.
type streamResult struct {
	stream Stream
	output protoreflect.MessageDescriptor

	mu     sync.Mutex
	err    error
	closed bool

	core.MapRow
}

var _ core.RowReader = (*streamResult)(nil)

// An unset field with presence reads nil.
func messageMap(m protoreflect.Message) map[string]any {
	fields := m.Descriptor().Fields()
	out := make(map[string]any, fields.Len())
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.HasPresence() && !m.Has(fd) {
			out[string(fd.Name())] = nil
			continue
		}
		out[string(fd.Name())] = fieldValue(fd, m.Get(fd))
	}
	return out
}

func fieldValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) any {
	switch {
	case fd.IsList():
		l := v.List()
		out := make([]any, l.Len())
		for i := range out {
			out[i] = singularValue(fd, l.Get(i))
		}
		return out
	case fd.IsMap():
		out := map[string]any{}
		v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
			out[k.String()] = singularValue(fd.MapValue(), mv)
			return true
		})
		return out
	}
	return singularValue(fd, v)
}

func singularValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) any {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		return v.Bool()
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind,
		protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return v.Int()
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return v.Uint()
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return v.Float()
	case protoreflect.StringKind:
		return v.String()
	case protoreflect.BytesKind:
		return v.Bytes()
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return string(ev.Name())
		}
		return int64(v.Enum())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		m := v.Message()
		if fd.Message().FullName() == timestampMessageName {
			f := m.Descriptor().Fields()
			return time.Unix(m.Get(f.ByName("seconds")).Int(), m.Get(f.ByName("nanos")).Int()).UTC()
		}
		return messageMap(m)
	}
	return nil
}

func (r *streamResult) Next(ctx context.Context) bool {
	r.mu.Lock()
	if r.closed || r.err != nil {
		r.mu.Unlock()
		return false
	}
	if err := ctx.Err(); err != nil {
		r.err = err
		r.mu.Unlock()
		return false
	}
	r.mu.Unlock()

	msg := dynamicpb.NewMessage(r.output)
	err := r.stream.Recv(msg)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	if err == nil {
		r.Set(messageMap(msg))
		return true
	}
	if errors.Is(err, io.EOF) {
		return false
	}
	r.err = MapStatus(err)
	return false
}

func (r *streamResult) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *streamResult) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	return r.stream.Close()
}
