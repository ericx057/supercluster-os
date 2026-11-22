package base

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type RpcAdapter struct {
	*BaseAdapter

	descriptors *DescriptorCache
	messages    *MessageBuilder
}

// NewRpcAdapter returns nil when b is nil.
func NewRpcAdapter(b *BaseAdapter) *RpcAdapter {
	if b == nil {
		return nil
	}
	return &RpcAdapter{
		BaseAdapter: b,
		descriptors: NewDescriptorCache(),
		messages:    NewMessageBuilder(),
	}
}

func (a *RpcAdapter) Descriptors() *DescriptorCache { return a.descriptors }

func (a *RpcAdapter) Messages() *MessageBuilder { return a.messages }

// WithDeadlineMetadata sets the "grpc-timeout" outgoing header from ctx.Deadline; ctx is
// returned unchanged when it has no deadline or the deadline has passed.
func (a *RpcAdapter) WithDeadlineMetadata(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return ctx
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "grpc-timeout", encodeGrpcTimeout(remaining))
}

// Picks the largest unit that keeps the number under nine digits, as grpc-go does.
func encodeGrpcTimeout(d time.Duration) string {
	const maxDigits = 99999999
	switch {
	case d >= time.Hour && int64(d/time.Hour) <= maxDigits:
		return strconv.FormatInt(int64(d/time.Hour), 10) + "H"
	case d >= time.Minute && int64(d/time.Minute) <= maxDigits:
		return strconv.FormatInt(int64(d/time.Minute), 10) + "M"
	case d >= time.Second && int64(d/time.Second) <= maxDigits:
		return strconv.FormatInt(int64(d/time.Second), 10) + "S"
	case d >= time.Millisecond && int64(d/time.Millisecond) <= maxDigits:
		return strconv.FormatInt(int64(d/time.Millisecond), 10) + "m"
	case d >= time.Microsecond && int64(d/time.Microsecond) <= maxDigits:
		return strconv.FormatInt(int64(d/time.Microsecond), 10) + "u"
	default:
		return strconv.FormatInt(int64(d), 10) + "n"
	}
}

// DescriptorCache loads each key at most once on success; failed loads are not cached.
type DescriptorCache struct {
	mu    sync.RWMutex
	files map[string]*protoregistry.Files
}

func NewDescriptorCache() *DescriptorCache {
	return &DescriptorCache{files: make(map[string]*protoregistry.Files)}
}

func (c *DescriptorCache) Resolve(
	sourceID string,
	loader func() (*protoregistry.Files, error),
) (*protoregistry.Files, error) {
	c.mu.RLock()
	if f, ok := c.files[sourceID]; ok {
		c.mu.RUnlock()
		return f, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if f, ok := c.files[sourceID]; ok {
		return f, nil
	}
	f, err := loader()
	if err != nil {
		return nil, err
	}
	c.files[sourceID] = f
	return f, nil
}

func (c *DescriptorCache) Invalidate(sourceID string) {
	c.mu.Lock()
	delete(c.files, sourceID)
	c.mu.Unlock()
}

type MessageBuilder struct{}

func NewMessageBuilder() *MessageBuilder { return &MessageBuilder{} }

// Build: a nil src yields a default-instance message.
func (b *MessageBuilder) Build(md protoreflect.MessageDescriptor, src map[string]any) (proto.Message, error) {
	if md == nil {
		return nil, core.New(core.INVALID_QUERY, "rpc_message_descriptor_nil")
	}
	msg := dynamicpb.NewMessage(md)
	if src == nil {
		return msg, nil
	}
	for name, raw := range src {
		fd := md.Fields().ByName(protoreflect.Name(name))
		if fd == nil {
			return nil, core.New(core.INVALID_QUERY, "rpc_message_unknown_field: "+name)
		}
		if err := b.setField(msg, fd, raw); err != nil {
			return nil, err
		}
	}
	return msg, nil
}

func (b *MessageBuilder) setField(msg *dynamicpb.Message, fd protoreflect.FieldDescriptor, raw any) error {
	if fd.IsList() {
		items, ok := raw.([]any)
		if !ok {
			return core.New(core.INVALID_QUERY, "rpc_message_repeated_not_list: "+string(fd.Name()))
		}
		list := msg.Mutable(fd).List()
		for _, item := range items {
			v, err := b.scalarValue(fd, item)
			if err != nil {
				return err
			}
			list.Append(v)
		}
		return nil
	}
	if fd.Kind() == protoreflect.MessageKind {
		nested, ok := raw.(map[string]any)
		if !ok {
			return core.New(core.INVALID_QUERY, "rpc_message_nested_not_map: "+string(fd.Name()))
		}
		sub, err := b.Build(fd.Message(), nested)
		if err != nil {
			return err
		}
		msg.Set(fd, protoreflect.ValueOfMessage(sub.ProtoReflect()))
		return nil
	}
	v, err := b.scalarValue(fd, raw)
	if err != nil {
		return err
	}
	msg.Set(fd, v)
	return nil
}

// Enum values may be the enum number or the value name.
func (b *MessageBuilder) scalarValue(fd protoreflect.FieldDescriptor, raw any) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.BoolKind:
		v, ok := raw.(bool)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfBool(v), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		v, ok := raw.(int32)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfInt32(v), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		v, ok := raw.(int64)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfInt64(v), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		v, ok := raw.(uint32)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfUint32(v), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, ok := raw.(uint64)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfUint64(v), nil
	case protoreflect.FloatKind:
		v, ok := raw.(float32)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfFloat32(v), nil
	case protoreflect.DoubleKind:
		v, ok := raw.(float64)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfFloat64(v), nil
	case protoreflect.StringKind:
		v, ok := raw.(string)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfString(v), nil
	case protoreflect.BytesKind:
		v, ok := raw.([]byte)
		if !ok {
			return protoreflect.Value{}, typeMismatch(fd)
		}
		return protoreflect.ValueOfBytes(v), nil
	case protoreflect.EnumKind:
		return enumValue(fd, raw)
	default:
		return protoreflect.Value{}, core.New(core.INVALID_QUERY,
			fmt.Sprintf("rpc_message_unsupported_kind: %s/%s", fd.Name(), fd.Kind()))
	}
}

func enumValue(fd protoreflect.FieldDescriptor, raw any) (protoreflect.Value, error) {
	switch v := raw.(type) {
	case int32:
		return protoreflect.ValueOfEnum(protoreflect.EnumNumber(v)), nil
	case string:
		ev := fd.Enum().Values().ByName(protoreflect.Name(v))
		if ev == nil {
			return protoreflect.Value{}, core.New(core.INVALID_QUERY, "rpc_message_enum_unknown: "+v)
		}
		return protoreflect.ValueOfEnum(ev.Number()), nil
	default:
		return protoreflect.Value{}, typeMismatch(fd)
	}
}

func typeMismatch(fd protoreflect.FieldDescriptor) error {
	return core.New(core.INVALID_QUERY, "rpc_message_type_mismatch: "+string(fd.Name()))
}
