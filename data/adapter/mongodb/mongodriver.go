//go:build integration

package mongodb

import (
	"context"
	"errors"
	"net"
	"sort"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	mongodrv "go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/writeconcern"
)

type mongoCodedError struct {
	code int
	err  error
}

func (e mongoCodedError) Code() int     { return e.code }
func (e mongoCodedError) Error() string { return e.err.Error() }
func (e mongoCodedError) Unwrap() error { return e.err }

// Without this shim every server error would reach ErrMap without its native code.
func translateMongoError(err error) error {
	var we mongodrv.WriteException
	if errors.As(err, &we) && len(we.WriteErrors) > 0 {
		return mongoCodedError{code: we.WriteErrors[0].Code, err: err}
	}
	var ce mongodrv.CommandError
	if errors.As(err, &ce) {
		return mongoCodedError{code: int(ce.Code), err: err}
	}
	return err
}

var (
	_ Driver     = (*realDriver)(nil)
	_ Client     = (*realClient)(nil)
	_ Database   = (*realDatabase)(nil)
	_ Collection = (*realCollection)(nil)
	_ Cursor     = (*realCursor)(nil)
	_ Session    = (*realSession)(nil)
)

func NewRealDriver() Driver { return &realDriver{} }

type realDriver struct{}

func (d *realDriver) Open(ctx context.Context, cfg MongoConfig) (Client, error) {
	opts := options.Client()
	if cfg.URI != "" {
		opts.ApplyURI(cfg.URI)
	} else {
		opts.SetHosts([]string{cfg.Host + ":" + strconv.Itoa(int(cfg.Port))})
	}
	if cfg.User != "" {
		cred := options.Credential{Username: cfg.User, Password: cfg.Password, PasswordSet: cfg.Password != ""}
		if opts.Auth != nil {
			cred.AuthSource, cred.AuthMechanism = opts.Auth.AuthSource, opts.Auth.AuthMechanism
		}
		opts.SetAuth(cred)
	}
	if cfg.ReplicaSet != "" {
		opts.SetReplicaSet(cfg.ReplicaSet)
	}
	if cfg.PoolSize > 0 {
		opts.SetMaxPoolSize(uint64(cfg.PoolSize))
	}
	if cfg.MaxLifetime > 0 {
		opts.SetMaxConnIdleTime(cfg.MaxLifetime)
	}

	// Also covers every member a mongodb+srv record or replica set names.
	if cfg.DialFunc != nil {
		opts.SetDialer(dialFunc(cfg.DialFunc))
	}
	c, err := mongodrv.Connect(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &realClient{c: c}, nil
}

type realClient struct {
	c *mongodrv.Client
}

func (c *realClient) Database(name string) Database { return &realDatabase{d: c.c.Database(name)} }
func (c *realClient) Ping(ctx context.Context) error {
	return c.c.Ping(ctx, nil)
}
func (c *realClient) Close(ctx context.Context) error { return c.c.Disconnect(ctx) }
func (c *realClient) StartSession() (Session, error) {
	s, err := c.c.StartSession()
	if err != nil {
		return nil, err
	}
	return &realSession{s: s}, nil
}

type realDatabase struct {
	d *mongodrv.Database
}

func (d *realDatabase) Collection(name string) Collection {
	return &realCollection{c: d.d.Collection(name), name: name}
}
func (d *realDatabase) ListCollectionNames(ctx context.Context) ([]string, error) {
	return d.d.ListCollectionNames(ctx, bson.D{})
}
func (d *realDatabase) RunCommand(ctx context.Context, cmd map[string]any) ([]byte, error) {
	res := d.d.RunCommand(ctx, mapToBsonD(cmd))
	if err := res.Err(); err != nil {
		return nil, err
	}
	return res.Raw()
}

type realCollection struct {
	c    *mongodrv.Collection
	name string
}

func (c *realCollection) Name() string { return c.name }
func (c *realCollection) EstimatedDocumentCount(ctx context.Context) (int64, error) {
	return c.c.EstimatedDocumentCount(ctx)
}
func (c *realCollection) Find(ctx context.Context, filter map[string]any, opts FindOptions) (Cursor, error) {
	o := options.Find()
	if opts.MaxTime > 0 {
		o.SetMaxTime(opts.MaxTime)
	}
	if opts.Skip > 0 {
		o.SetSkip(opts.Skip)
	}
	if opts.Limit > 0 {
		o.SetLimit(opts.Limit)
	}
	if len(opts.Projection) > 0 {
		o.SetProjection(intMapToBsonD(opts.Projection))
	}
	if len(opts.Sort) > 0 {
		o.SetSort(intMapToBsonD(opts.Sort))
	}
	cur, err := c.c.Find(ctx, mapToBsonD(filter), o)
	if err != nil {
		return nil, translateMongoError(err)
	}
	return &realCursor{c: cur}, nil
}
func (c *realCollection) InsertOne(ctx context.Context, doc map[string]any, opts WriteOptions) (InsertResult, error) {
	o := options.InsertOne()
	tctx, tcancel := ctxWithMaxTime(ctx, opts.MaxTime)
	defer tcancel()
	res, err := c.c.InsertOne(tctx, mapToBsonD(doc), o)
	if err != nil {
		return InsertResult{}, translateMongoError(err)
	}
	return InsertResult{InsertedCount: 1, InsertedID: res.InsertedID}, nil
}
func (c *realCollection) UpdateOne(ctx context.Context, filter map[string]any, update map[string]any, opts WriteOptions) (UpdateResult, error) {
	tctx, tcancel := ctxWithMaxTime(ctx, opts.MaxTime)
	defer tcancel()
	res, err := c.c.UpdateOne(tctx, mapToBsonD(filter), mapToBsonD(update))
	if err != nil {
		return UpdateResult{}, translateMongoError(err)
	}
	return UpdateResult{MatchedCount: res.MatchedCount, ModifiedCount: res.ModifiedCount, UpsertedID: res.UpsertedID}, nil
}
func (c *realCollection) ReplaceOne(ctx context.Context, filter map[string]any, replacement map[string]any, opts WriteOptions) (UpdateResult, error) {
	o := options.Replace().SetUpsert(opts.Upsert)
	tctx, tcancel := ctxWithMaxTime(ctx, opts.MaxTime)
	defer tcancel()
	res, err := c.c.ReplaceOne(tctx, mapToBsonD(filter), mapToBsonD(replacement), o)
	if err != nil {
		return UpdateResult{}, translateMongoError(err)
	}
	return UpdateResult{MatchedCount: res.MatchedCount, ModifiedCount: res.ModifiedCount, UpsertedID: res.UpsertedID}, nil
}
func (c *realCollection) DeleteOne(ctx context.Context, filter map[string]any, opts WriteOptions) (DeleteResult, error) {
	tctx, tcancel := ctxWithMaxTime(ctx, opts.MaxTime)
	defer tcancel()
	res, err := c.c.DeleteOne(tctx, mapToBsonD(filter))
	if err != nil {
		return DeleteResult{}, translateMongoError(err)
	}
	return DeleteResult{DeletedCount: res.DeletedCount}, nil
}
func (c *realCollection) Aggregate(ctx context.Context, pipeline []map[string]any, opts AggregateOptions) (Cursor, error) {
	o := options.Aggregate()
	if opts.MaxTime > 0 {
		o.SetMaxTime(opts.MaxTime)
	}
	stages := make(bson.A, 0, len(pipeline))
	for _, s := range pipeline {
		stages = append(stages, mapToBsonD(s))
	}
	cur, err := c.c.Aggregate(ctx, stages, o)
	if err != nil {
		return nil, translateMongoError(err)
	}
	return &realCursor{c: cur}, nil
}
func (c *realCollection) Sample(ctx context.Context, size int) (Cursor, error) {
	pipeline := bson.A{bson.D{{Key: "$sample", Value: bson.D{{Key: "size", Value: size}}}}}
	cur, err := c.c.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	return &realCursor{c: cur}, nil
}

type realCursor struct {
	c *mongodrv.Cursor
}

func (c *realCursor) Next(ctx context.Context) bool { return c.c.Next(ctx) }
func (c *realCursor) Decode() (map[string]any, error) {
	out := map[string]any{}
	if err := c.c.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}
func (c *realCursor) Err() error                      { return c.c.Err() }
func (c *realCursor) Close(ctx context.Context) error { return c.c.Close(ctx) }
func (c *realCursor) ID() int64                       { return c.c.ID() }

type realSession struct {
	s mongodrv.Session
}

func (s *realSession) StartTransaction(opts TransactionOptions) error {
	o := options.Transaction()
	switch opts.ReadConcern {
	case "snapshot":
		o.SetReadConcern(readconcern.Snapshot())
	case "majority":
		o.SetReadConcern(readconcern.Majority())
	case "local":
		o.SetReadConcern(readconcern.Local())
	case "linearizable":
		o.SetReadConcern(readconcern.Linearizable())
	case "available":
		o.SetReadConcern(readconcern.Available())
	}
	switch opts.WriteConcern {
	case "majority":
		o.SetWriteConcern(writeconcern.Majority())
	}
	return s.s.StartTransaction(o)
}
func (s *realSession) Bind(ctx context.Context) context.Context {
	return mongodrv.NewSessionContext(ctx, s.s)
}
func (s *realSession) CommitTransaction(ctx context.Context) error { return s.s.CommitTransaction(ctx) }
func (s *realSession) AbortTransaction(ctx context.Context) error  { return s.s.AbortTransaction(ctx) }
func (s *realSession) EndSession(ctx context.Context)              { s.s.EndSession(ctx) }

func mapToBsonD(m map[string]any) bson.D {
	if len(m) == 0 {
		return bson.D{}
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(bson.D, 0, len(keys))
	for _, k := range keys {
		out = append(out, bson.E{Key: k, Value: bsonValue(m[k])})
	}
	return out
}

func bsonValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return mapToBsonD(tv)
	case []any:
		out := make([]any, len(tv))
		for i, e := range tv {
			out[i] = bsonValue(e)
		}
		return out
	default:
		return v
	}
}

func intMapToBsonD(m map[string]int) bson.D {
	if len(m) == 0 {
		return bson.D{}
	}
	out := make(bson.D, 0, len(m))
	for k, v := range m {
		out = append(out, bson.E{Key: k, Value: v})
	}
	return out
}

// For ops without a MaxTime option, the ctx deadline carries the budget instead.
func ctxWithMaxTime(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

func (f dialFunc) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return f(ctx, network, addr)
}
