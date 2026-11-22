package grpc

import (
	"context"
	"encoding/base64"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

func fileDescriptorSetFixture(t *testing.T) (*protoregistry.Files, *descriptorpb.FileDescriptorSet) {
	t.Helper()
	cfg, err := ParseGrpcConfig(validHappyPathOptions(t))
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	if cfg.DescriptorFiles == nil {
		t.Fatal("setup: DescriptorFiles nil")
	}
	bs, err := base64.StdEncoding.DecodeString(minimalDescriptorSetB64(t))
	if err != nil {
		t.Fatalf("setup b64: %v", err)
	}
	set := new(descriptorpb.FileDescriptorSet)
	if err := proto.Unmarshal(bs, set); err != nil {
		t.Fatalf("setup unmarshal: %v", err)
	}
	return cfg.DescriptorFiles, set
}

func TestStaticSource_FilesReturnsInjectedRegistry(t *testing.T) {
	t.Parallel()
	files, _ := fileDescriptorSetFixture(t)
	src := NewStaticSource(files)

	got, err := src.Files(context.Background())
	if err != nil {
		t.Fatalf("Files: %v", err)
	}
	if got != files {
		t.Errorf("Files: got %p, want %p", got, files)
	}
}

func TestStaticSource_FilesNilRegistryReturnsError(t *testing.T) {
	t.Parallel()
	src := NewStaticSource(nil)
	if _, err := src.Files(context.Background()); err == nil {
		t.Error("expected error for nil files")
	}
}

func TestReflectionSource_OnceSemantics(t *testing.T) {
	t.Parallel()
	_, set := fileDescriptorSetFixture(t)

	var calls atomic.Int64
	fetch := func(_ context.Context) (*descriptorpb.FileDescriptorSet, error) {
		calls.Add(1)
		return set, nil
	}
	src := NewReflectionSource(fetch)

	const goroutines = 25
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := src.Files(context.Background()); err != nil {
				t.Errorf("Files: %v", err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Errorf("fetch called %d times, want 1", calls.Load())
	}
}

func TestReflectionSource_FetchErrorNotMemoised(t *testing.T) {
	t.Parallel()
	_, set := fileDescriptorSetFixture(t)

	sentinel := errors.New("transient")
	var calls atomic.Int64
	fetch := func(_ context.Context) (*descriptorpb.FileDescriptorSet, error) {
		n := calls.Add(1)
		if n == 1 {
			return nil, sentinel
		}
		return set, nil
	}
	src := NewReflectionSource(fetch)

	if _, err := src.Files(context.Background()); !errors.Is(err, sentinel) {
		t.Fatalf("first call: got err=%v, want %v", err, sentinel)
	}
	if _, err := src.Files(context.Background()); err != nil {
		t.Fatalf("second call: %v", err)
	}
	if calls.Load() != 2 {
		t.Errorf("fetch called %d times, want 2", calls.Load())
	}
}

func TestReflectionSource_FetchEmptySetFails(t *testing.T) {
	t.Parallel()
	fetch := func(_ context.Context) (*descriptorpb.FileDescriptorSet, error) {
		return new(descriptorpb.FileDescriptorSet), nil
	}
	src := NewReflectionSource(fetch)

	_, err := src.Files(context.Background())
	if err == nil {
		t.Error("empty FileDescriptorSet should not parse")
	}
}

func TestReflectionSource_NilFetchReturnsError(t *testing.T) {
	t.Parallel()
	src := NewReflectionSource(nil)
	if _, err := src.Files(context.Background()); err == nil {
		t.Error("expected error when fetch is nil")
	}
}
