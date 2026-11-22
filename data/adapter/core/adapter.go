package core

import "context"

// Adapter methods return *Error. Optional methods (Stream, Transaction, Subscribe) return
// FEATURE_DISABLED unless Capabilities advertises them.
type Adapter interface {
	ID() AdapterID

	Version() string

	Capabilities() Capabilities

	Connect(ctx context.Context, cfg ConnectionConfig) (Connection, error)

	Ping(ctx context.Context, conn Connection) error

	HealthCheck(ctx context.Context, conn Connection) (Health, error)

	// Close is idempotent.
	Close(conn Connection) error

	Introspect(ctx context.Context, conn Connection) (Schema, error)

	// Query's Result carries metadata only; row values flow through Stream.
	Query(ctx context.Context, conn Connection, q Query) (Result, error)

	Mutate(ctx context.Context, conn Connection, m Mutation) (Result, error)

	Stream(ctx context.Context, conn Connection, q Query) (ResultStream, error)

	Transaction(ctx context.Context, conn Connection, fn TxnFunc) error

	Subscribe(ctx context.Context, conn Connection, sub Subscription) (Watch, error)
}
