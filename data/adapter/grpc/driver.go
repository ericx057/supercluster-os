package grpc

import (
	"context"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// Implementations must be safe for concurrent use.
type Driver interface {
	// On error the caller must not inspect resp.
	UnaryInvoke(ctx context.Context, method string, req, resp proto.Message, md metadata.MD) error

	// The caller must close the returned Stream.
	NewStream(ctx context.Context, method string, req proto.Message, md metadata.MD) (Stream, error)

	// UnaryInvoke and NewStream must return an error after Close.
	Close() error
}

type Stream interface {
	// Recv returns io.EOF when the server has closed its send side.
	Recv(msg proto.Message) error

	Close() error
}
