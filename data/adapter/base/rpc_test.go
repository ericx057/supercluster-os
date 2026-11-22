package base

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

var (
	testFilesOnce sync.Once
	testFiles     *protoregistry.Files
	testMsgDesc   protoreflect.MessageDescriptor
)

func initTestFiles(t *testing.T) (*protoregistry.Files, protoreflect.MessageDescriptor) {
	t.Helper()
	testFilesOnce.Do(func() {
		fdp := buildTestFDP()
		fd, err := protodesc.NewFile(fdp, nil)
		if err != nil {
			panic(fmt.Sprintf("buildTestFDP: %v", err))
		}
		files := new(protoregistry.Files)
		if err := files.RegisterFile(fd); err != nil {
			panic(fmt.Sprintf("RegisterFile: %v", err))
		}
		testFiles = files
		testMsgDesc = fd.Messages().ByName("TestMsg")
		if testMsgDesc == nil {
			panic("TestMsg not found in descriptor")
		}
	})
	if testMsgDesc == nil {
		t.Fatal("testMsgDesc is nil after init")
	}
	return testFiles, testMsgDesc
}

func buildTestFDP() *descriptorpb.FileDescriptorProto {
	statusEnum := &descriptorpb.EnumDescriptorProto{
		Name: proto.String("Status"),
		Value: []*descriptorpb.EnumValueDescriptorProto{
			{Name: proto.String("UNKNOWN"), Number: proto.Int32(0)},
			{Name: proto.String("ACTIVE"), Number: proto.Int32(1)},
			{Name: proto.String("INACTIVE"), Number: proto.Int32(2)},
		},
	}

	innerMsg := &descriptorpb.DescriptorProto{
		Name: proto.String("Inner"),
		Field: []*descriptorpb.FieldDescriptorProto{
			{
				Name:   proto.String("value"),
				Number: proto.Int32(1),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			},
		},
	}

	testMsg := &descriptorpb.DescriptorProto{
		Name: proto.String("TestMsg"),
		Field: []*descriptorpb.FieldDescriptorProto{
			{Name: proto.String("flag"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum()},
			{Name: proto.String("count"), Number: proto.Int32(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()},
			{Name: proto.String("big"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
			{Name: proto.String("label"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
			{Name: proto.String("blob"), Number: proto.Int32(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum()},
			{Name: proto.String("score"), Number: proto.Int32(6), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_DOUBLE.Enum()},
			{Name: proto.String("uid"), Number: proto.Int32(7), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_UINT32.Enum()},
			{Name: proto.String("biguid"), Number: proto.Int32(8), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_UINT64.Enum()},
			{Name: proto.String("weight"), Number: proto.Int32(9), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_FLOAT.Enum()},
			{
				Name:     proto.String("status"),
				Number:   proto.Int32(10),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(),
				TypeName: proto.String(".testpkg.Status"),
			},
			{
				Name:     proto.String("sub"),
				Number:   proto.Int32(11),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
				TypeName: proto.String(".testpkg.Inner"),
			},
			{Name: proto.String("ids"), Number: proto.Int32(12), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()},
		},
	}

	syntax := "proto3"
	return &descriptorpb.FileDescriptorProto{
		Name:        proto.String("testpkg/test.proto"),
		Package:     proto.String("testpkg"),
		Syntax:      &syntax,
		EnumType:    []*descriptorpb.EnumDescriptorProto{statusEnum},
		MessageType: []*descriptorpb.DescriptorProto{innerMsg, testMsg},
	}
}

func TestDescriptorCache_Resolve_OncePerKey(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)
	_ = md

	cache := NewDescriptorCache()
	var calls int64
	var mu sync.Mutex

	loader := func() (*protoregistry.Files, error) {
		mu.Lock()
		calls++
		mu.Unlock()
		f := new(protoregistry.Files)
		return f, nil
	}

	const goroutines = 50
	var wg sync.WaitGroup
	results := make([]*protoregistry.Files, goroutines)
	errs := make([]error, goroutines)

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		i := i
		go func() {
			defer wg.Done()
			results[i], errs[i] = cache.Resolve("key1", loader)
		}()
	}
	wg.Wait()

	mu.Lock()
	gotCalls := calls
	mu.Unlock()

	if gotCalls != 1 {
		t.Errorf("loader called %d times, want 1", gotCalls)
	}
	for i, err := range errs {
		if err != nil {
			t.Errorf("goroutine %d: unexpected error %v", i, err)
		}
	}
	for i := 1; i < goroutines; i++ {
		if results[i] != results[0] {
			t.Errorf("goroutine %d got different Files pointer", i)
		}
	}
}

func TestDescriptorCache_Resolve_DifferentKeys_DifferentResults(t *testing.T) {
	t.Parallel()
	cache := NewDescriptorCache()

	fileA := new(protoregistry.Files)
	fileB := new(protoregistry.Files)

	got1, err1 := cache.Resolve("keyA", func() (*protoregistry.Files, error) { return fileA, nil })
	got2, err2 := cache.Resolve("keyB", func() (*protoregistry.Files, error) { return fileB, nil })

	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: %v %v", err1, err2)
	}
	if got1 != fileA {
		t.Error("keyA: got wrong Files")
	}
	if got2 != fileB {
		t.Error("keyB: got wrong Files")
	}
	if got1 == got2 {
		t.Error("keyA and keyB should yield different Files pointers")
	}
}

func TestDescriptorCache_Resolve_LoaderError_NotCached(t *testing.T) {
	t.Parallel()
	cache := NewDescriptorCache()

	sentinel := errors.New("transient failure")
	callCount := 0
	loader := func() (*protoregistry.Files, error) {
		callCount++
		if callCount == 1 {
			return nil, sentinel
		}
		return new(protoregistry.Files), nil
	}

	got, err := cache.Resolve("retry-key", loader)
	if got != nil || !errors.Is(err, sentinel) {
		t.Fatalf("first call: got=%v err=%v, want nil/sentinel", got, err)
	}

	got2, err2 := cache.Resolve("retry-key", loader)
	if err2 != nil || got2 == nil {
		t.Fatalf("second call: got=%v err=%v, want non-nil/nil", got2, err2)
	}
	if callCount != 2 {
		t.Errorf("loader called %d times, want 2", callCount)
	}
}

func TestDescriptorCache_Invalidate_ForcesReload(t *testing.T) {
	t.Parallel()
	cache := NewDescriptorCache()

	callCount := 0
	loader := func() (*protoregistry.Files, error) {
		callCount++
		return new(protoregistry.Files), nil
	}

	first, err := cache.Resolve("inv-key", loader)
	if err != nil {
		t.Fatalf("first resolve: %v", err)
	}
	cache.Invalidate("inv-key")

	second, err := cache.Resolve("inv-key", loader)
	if err != nil {
		t.Fatalf("second resolve: %v", err)
	}
	if callCount != 2 {
		t.Errorf("loader called %d times after Invalidate, want 2", callCount)
	}
	if first == second {
		t.Error("expected a new *Files after Invalidate")
	}
}

func TestMessageBuilder_Build_HappyPath_Scalars(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	src := map[string]any{
		"flag":  true,
		"count": int32(42),
		"big":   int64(999),
		"label": "hello",
		"blob":  []byte{0x01, 0x02},
		"score": float64(3.14),
	}
	msg, err := b.Build(md, src)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("got nil message")
	}
	dm := msg.(*dynamicpb.Message)
	flagFD := md.Fields().ByName("flag")
	if !dm.Get(flagFD).Bool() {
		t.Error("flag: expected true")
	}
	countFD := md.Fields().ByName("count")
	if dm.Get(countFD).Int() != 42 {
		t.Errorf("count: got %d, want 42", dm.Get(countFD).Int())
	}
}

func TestMessageBuilder_Build_RejectsUnknownField(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	_, err := b.Build(md, map[string]any{"no_such_field": "x"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("code: got %v, want INVALID_QUERY", ce.Code)
	}
	if !strings.Contains(ce.Message, "rpc_message_unknown_field") {
		t.Errorf("token: message %q does not contain rpc_message_unknown_field", ce.Message)
	}
}

func TestMessageBuilder_Build_RejectsTypeMismatch(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	_, err := b.Build(md, map[string]any{"count": "not-an-int"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_type_mismatch")
}

func TestMessageBuilder_Build_RepeatedScalar(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	msg, err := b.Build(md, map[string]any{"ids": []any{int32(1), int32(2), int32(3)}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dm := msg.(*dynamicpb.Message)
	idsFD := md.Fields().ByName("ids")
	list := dm.Get(idsFD).List()
	if list.Len() != 3 {
		t.Errorf("ids length: got %d, want 3", list.Len())
	}
	if list.Get(0).Int() != 1 || list.Get(1).Int() != 2 || list.Get(2).Int() != 3 {
		t.Errorf("ids values unexpected")
	}
}

func TestMessageBuilder_Build_RepeatedRejectsScalar(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	_, err := b.Build(md, map[string]any{"ids": int32(99)})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_repeated_not_list")
}

func TestMessageBuilder_Build_NestedMessage(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	msg, err := b.Build(md, map[string]any{
		"sub": map[string]any{"value": "nested-value"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dm := msg.(*dynamicpb.Message)
	subFD := md.Fields().ByName("sub")
	subMsg := dm.Get(subFD).Message().Interface().(*dynamicpb.Message)
	valFD := subFD.Message().Fields().ByName("value")
	if got := subMsg.Get(valFD).String(); got != "nested-value" {
		t.Errorf("nested value: got %q, want %q", got, "nested-value")
	}
}

func TestMessageBuilder_Build_NestedRejectsScalar(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	_, err := b.Build(md, map[string]any{"sub": "not-a-map"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_nested_not_map")
}

func TestMessageBuilder_Build_EnumAcceptsNumber(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	msg, err := b.Build(md, map[string]any{"status": int32(1)})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dm := msg.(*dynamicpb.Message)
	statusFD := md.Fields().ByName("status")
	if dm.Get(statusFD).Enum() != 1 {
		t.Errorf("status: got %v, want 1", dm.Get(statusFD).Enum())
	}
}

func TestMessageBuilder_Build_EnumAcceptsName(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	msg, err := b.Build(md, map[string]any{"status": "ACTIVE"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dm := msg.(*dynamicpb.Message)
	statusFD := md.Fields().ByName("status")
	if dm.Get(statusFD).Enum() != 1 {
		t.Errorf("status after name resolve: got %v, want 1 (ACTIVE)", dm.Get(statusFD).Enum())
	}
}

func TestMessageBuilder_Build_EnumRejectsUnknownName(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	_, err := b.Build(md, map[string]any{"status": "NO_SUCH_VALUE"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_enum_unknown")
}

func TestMessageBuilder_Build_NilSrcReturnsEmpty(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	msg, err := b.Build(md, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg == nil {
		t.Fatal("got nil message for nil src")
	}
}

func TestRpcAdapter_WithDeadlineMetadata_AddsTimeout(t *testing.T) {
	t.Parallel()

	a := NewRpcAdapter(&BaseAdapter{})
	if a == nil {
		t.Fatal("NewRpcAdapter returned nil for non-nil BaseAdapter")
	}

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(250*time.Millisecond))
	defer cancel()

	enriched := a.WithDeadlineMetadata(ctx)
	if enriched == nil {
		t.Fatal("WithDeadlineMetadata returned nil context")
	}

	md, ok := metadata.FromOutgoingContext(enriched)
	if !ok {
		t.Fatal("no outgoing metadata found")
	}
	vals := md.Get("grpc-timeout")
	if len(vals) == 0 {
		t.Fatal("grpc-timeout metadata key absent")
	}
	v := vals[0]
	if v == "" {
		t.Error("grpc-timeout value is empty")
	}
	last := v[len(v)-1]
	if last != 'H' && last != 'M' && last != 'S' && last != 'm' && last != 'u' && last != 'n' {
		t.Errorf("grpc-timeout unit unexpected: %q", string(last))
	}
}

func TestRpcAdapter_WithDeadlineMetadata_NoDeadline_Unchanged(t *testing.T) {
	t.Parallel()

	a := NewRpcAdapter(&BaseAdapter{})
	ctx := context.Background()
	enriched := a.WithDeadlineMetadata(ctx)

	if enriched == nil {
		t.Fatal("WithDeadlineMetadata returned nil context")
	}
	md, ok := metadata.FromOutgoingContext(enriched)
	if ok && len(md.Get("grpc-timeout")) > 0 {
		t.Error("grpc-timeout injected into a context with no deadline")
	}
}

func TestNewRpcAdapter_NilBase_ReturnsNil(t *testing.T) {
	t.Parallel()
	if got := NewRpcAdapter(nil); got != nil {
		t.Errorf("expected nil, got %v", got)
	}
}

func assertRpcError(t *testing.T, err error, code core.ErrorCode, token string) {
	t.Helper()
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != code {
		t.Errorf("code: got %v, want %v", ce.Code, code)
	}
	if !strings.Contains(ce.Message, token) {
		t.Errorf("token: message %q does not contain %q", ce.Message, token)
	}
}

func TestRpcAdapter_Accessors(t *testing.T) {
	t.Parallel()
	a := NewRpcAdapter(&BaseAdapter{})
	if a.Descriptors() == nil {
		t.Error("Descriptors() returned nil")
	}
	if a.Messages() == nil {
		t.Error("Messages() returned nil")
	}
}

func TestRpcAdapter_WithDeadlineMetadata_NilContext(t *testing.T) {
	t.Parallel()
	a := NewRpcAdapter(&BaseAdapter{})
	//nolint:staticcheck // explicit nil ctx is the test fixture.
	if got := a.WithDeadlineMetadata(nil); got != nil {
		t.Errorf("nil ctx in → nil ctx out: got %v", got)
	}
}

func TestRpcAdapter_WithDeadlineMetadata_ExpiredDeadline(t *testing.T) {
	t.Parallel()
	a := NewRpcAdapter(&BaseAdapter{})
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	enriched := a.WithDeadlineMetadata(ctx)
	md, ok := metadata.FromOutgoingContext(enriched)
	if ok && len(md.Get("grpc-timeout")) > 0 {
		t.Error("expired deadline must not produce grpc-timeout metadata")
	}
}

func TestEncodeGrpcTimeout_AllUnits(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		d    time.Duration
		want string
	}{
		{name: "hours", d: 2 * time.Hour, want: "2H"},
		{name: "minutes", d: 5 * time.Minute, want: "5M"},
		{name: "seconds", d: 30 * time.Second, want: "30S"},
		{name: "milliseconds", d: 250 * time.Millisecond, want: "250m"},
		{name: "microseconds", d: 500 * time.Microsecond, want: "500u"},
		{name: "nanoseconds", d: 123 * time.Nanosecond, want: "123n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := encodeGrpcTimeout(c.d)
			if got != c.want {
				t.Errorf("encodeGrpcTimeout(%v) = %q, want %q", c.d, got, c.want)
			}
		})
	}
}

func TestMessageBuilder_Build_NilDescriptor(t *testing.T) {
	t.Parallel()
	b := NewMessageBuilder()
	_, err := b.Build(nil, map[string]any{"x": 1})
	if err == nil {
		t.Fatal("expected error for nil descriptor")
	}
	assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_descriptor_nil")
}

func TestMessageBuilder_Build_AllScalarKinds(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	b := NewMessageBuilder()
	src := map[string]any{
		"uid":    uint32(7),
		"biguid": uint64(8),
		"weight": float32(2.5),
		"blob":   []byte{0xff},
	}
	msg, err := b.Build(md, src)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dm := msg.(*dynamicpb.Message)
	if dm.Get(md.Fields().ByName("uid")).Uint() != 7 {
		t.Errorf("uid mismatch")
	}
	if dm.Get(md.Fields().ByName("biguid")).Uint() != 8 {
		t.Errorf("biguid mismatch")
	}
	if dm.Get(md.Fields().ByName("weight")).Float() != float64(float32(2.5)) {
		t.Errorf("weight mismatch")
	}
	if string(dm.Get(md.Fields().ByName("blob")).Bytes()) != "\xff" {
		t.Errorf("blob mismatch")
	}
}

func TestMessageBuilder_Build_TypeMismatch_PerKind(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)

	cases := []struct {
		field string
		val   any
	}{
		{"flag", "not-bool"},
		{"count", "not-int32"},
		{"big", "not-int64"},
		{"uid", "not-uint32"},
		{"biguid", "not-uint64"},
		{"weight", "not-float32"},
		{"score", "not-float64"},
		{"label", 123},
		{"blob", "not-bytes"},
		{"status", true},
	}
	b := NewMessageBuilder()
	for _, c := range cases {
		t.Run(c.field, func(t *testing.T) {
			_, err := b.Build(md, map[string]any{c.field: c.val})
			if err == nil {
				t.Fatalf("expected mismatch error for %s", c.field)
			}
			assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_type_mismatch")
		})
	}
}

func TestMessageBuilder_Build_RepeatedItemTypeMismatch(t *testing.T) {
	t.Parallel()
	_, md := initTestFiles(t)
	b := NewMessageBuilder()
	_, err := b.Build(md, map[string]any{"ids": []any{int32(1), "not-int32"}})
	if err == nil {
		t.Fatal("expected error for repeated element mismatch")
	}
	assertRpcError(t, err, core.INVALID_QUERY, "rpc_message_type_mismatch")
}
