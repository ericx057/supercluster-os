package mongodb

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Driver interface {
	Open(ctx context.Context, cfg MongoConfig) (Client, error)
}

type Client interface {
	Database(name string) Database
	Ping(ctx context.Context) error
	Close(ctx context.Context) error
	StartSession() (Session, error)
}

type Session interface {
	// Bind returns a ctx that routes driver operations through this session's transaction.
	Bind(ctx context.Context) context.Context
	StartTransaction(opts TransactionOptions) error
	CommitTransaction(ctx context.Context) error
	AbortTransaction(ctx context.Context) error
	EndSession(ctx context.Context)
}

type TransactionOptions struct {
	ReadConcern  string
	WriteConcern string
	ReadOnly     bool
}

type Database interface {
	Collection(name string) Collection
	ListCollectionNames(ctx context.Context) ([]string, error)
	RunCommand(ctx context.Context, cmd map[string]any) ([]byte, error)
}

type Collection interface {
	Name() string
	EstimatedDocumentCount(ctx context.Context) (int64, error)
	Find(ctx context.Context, filter map[string]any, opts FindOptions) (Cursor, error)
	InsertOne(ctx context.Context, doc map[string]any, opts WriteOptions) (InsertResult, error)
	UpdateOne(ctx context.Context, filter map[string]any, update map[string]any, opts WriteOptions) (UpdateResult, error)
	ReplaceOne(ctx context.Context, filter map[string]any, replacement map[string]any, opts WriteOptions) (UpdateResult, error)
	DeleteOne(ctx context.Context, filter map[string]any, opts WriteOptions) (DeleteResult, error)
	Aggregate(ctx context.Context, pipeline []map[string]any, opts AggregateOptions) (Cursor, error)
	Sample(ctx context.Context, size int) (Cursor, error)
}

type Cursor interface {
	Next(ctx context.Context) bool
	Decode() (map[string]any, error)
	Err() error
	Close(ctx context.Context) error
	ID() int64
}

type FindOptions struct {
	Projection map[string]int
	Sort       map[string]int
	Skip       int64
	Limit      int64
	MaxTime    time.Duration
}

type WriteOptions struct {
	Upsert  bool
	MaxTime time.Duration
}

type AggregateOptions struct {
	MaxTime time.Duration
}

type InsertResult struct {
	InsertedCount int64
	InsertedID    any
}

type UpdateResult struct {
	MatchedCount  int64
	ModifiedCount int64
	UpsertedID    any
}

type DeleteResult struct {
	DeletedCount int64
}

var _ core.AdapterID = ""
