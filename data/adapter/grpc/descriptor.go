package grpc

import (
	"context"
	"errors"
	"sync"

	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Implementations must be safe for concurrent use.
type DescriptorSource interface {
	Files(ctx context.Context) (*protoregistry.Files, error)
}

type StaticSource struct {
	files *protoregistry.Files
}

func NewStaticSource(files *protoregistry.Files) *StaticSource {
	return &StaticSource{files: files}
}

func (s *StaticSource) Files(_ context.Context) (*protoregistry.Files, error) {
	if s.files == nil {
		return nil, errors.New("grpc: StaticSource files is nil")
	}
	return s.files, nil
}

type ReflectionFetcher func(ctx context.Context) (*descriptorpb.FileDescriptorSet, error)

// Failures are not memoised, so the next Files call retries.
type ReflectionSource struct {
	mu    sync.Mutex
	files *protoregistry.Files
	fetch ReflectionFetcher
}

func NewReflectionSource(fetch ReflectionFetcher) *ReflectionSource {
	return &ReflectionSource{fetch: fetch}
}

func (s *ReflectionSource) Files(ctx context.Context) (*protoregistry.Files, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.files != nil {
		return s.files, nil
	}
	if s.fetch == nil {
		return nil, errors.New("grpc: ReflectionSource fetch is nil")
	}
	set, err := s.fetch(ctx)
	if err != nil {
		return nil, err
	}
	files, err := parseFileDescriptorSet(set)
	if err != nil {
		return nil, err
	}
	s.files = files
	return files, nil
}

func parseFileDescriptorSet(set *descriptorpb.FileDescriptorSet) (*protoregistry.Files, error) {
	if set == nil || len(set.File) == 0 {
		return nil, errors.New("grpc: FileDescriptorSet is empty")
	}
	files := new(protoregistry.Files)
	for _, fileProto := range set.File {
		fd, err := protodesc.NewFile(fileProto, files)
		if err != nil {
			return nil, err
		}
		if err := files.RegisterFile(fd); err != nil {
			return nil, err
		}
	}
	return files, nil
}

var (
	_ DescriptorSource = (*StaticSource)(nil)
	_ DescriptorSource = (*ReflectionSource)(nil)
)
