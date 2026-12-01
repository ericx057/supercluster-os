package mongodb

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

type recordedOp struct {
	Kind       string
	Database   string
	Collection string
	Filter     map[string]any
	Document   map[string]any
	Update     map[string]any
	Pipeline   []map[string]any
	Command    map[string]any
	SampleSize int
	FindOpts   FindOptions
	WriteOpts  WriteOptions
	AggOpts    AggregateOptions
}

type fakeDriver struct {
	errOpen       error
	dialedConfigs []MongoConfig
	client        *fakeClient
	mu            sync.Mutex
}

func (d *fakeDriver) Open(_ context.Context, cfg MongoConfig) (Client, error) {
	if d.errOpen != nil {
		return nil, d.errOpen
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dialedConfigs = append(d.dialedConfigs, cfg)
	if d.client == nil {
		d.client = newFakeClient()
	}
	return d.client, nil
}

type fakeClient struct {
	mu          sync.Mutex
	databases   map[string]*fakeDatabase
	closed      bool
	PingErr     error
	CloseErr    error
	commitCount atomic.Int32
	abortCount  atomic.Int32
	lastTxnOpts TransactionOptions
}

func newFakeClient() *fakeClient {
	return &fakeClient{databases: map[string]*fakeDatabase{}}
}

func (c *fakeClient) Database(name string) Database {
	c.mu.Lock()
	defer c.mu.Unlock()
	if db, ok := c.databases[name]; ok {
		return db
	}
	db := newFakeDatabase(name)
	c.databases[name] = db
	return db
}

func (c *fakeClient) Ping(_ context.Context) error { return c.PingErr }

func (c *fakeClient) Close(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return c.CloseErr
}

func (c *fakeClient) StartSession() (Session, error) {
	return &fakeSession{parent: c}, nil
}

type fakeSession struct {
	parent *fakeClient
}

func (s *fakeSession) StartTransaction(opts TransactionOptions) error {
	s.parent.mu.Lock()
	s.parent.lastTxnOpts = opts
	s.parent.mu.Unlock()
	return nil
}
func (s *fakeSession) CommitTransaction(_ context.Context) error {
	s.parent.commitCount.Add(1)
	return nil
}
func (s *fakeSession) AbortTransaction(_ context.Context) error {
	s.parent.abortCount.Add(1)
	return nil
}
func (s *fakeSession) EndSession(_ context.Context) {}

type fakeSessionKey struct{}

func (s *fakeSession) Bind(ctx context.Context) context.Context {
	return context.WithValue(ctx, fakeSessionKey{}, s)
}

type fakeDatabase struct {
	name               string
	mu                 sync.Mutex
	collections        map[string]*fakeCollection
	tape               []recordedOp
	RunCommandResult   []byte
	RunCommandErr      error
	ListCollectionsErr error
}

func newFakeDatabase(name string) *fakeDatabase {
	return &fakeDatabase{
		name:        name,
		collections: map[string]*fakeCollection{},
	}
}

func (db *fakeDatabase) Collection(name string) Collection {
	db.mu.Lock()
	defer db.mu.Unlock()
	if c, ok := db.collections[name]; ok {
		return c
	}
	c := newFakeCollection(db, name)
	db.collections[name] = c
	return c
}

func (db *fakeDatabase) ListCollectionNames(_ context.Context) ([]string, error) {
	if db.ListCollectionsErr != nil {
		return nil, db.ListCollectionsErr
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make([]string, 0, len(db.collections))
	for name := range db.collections {
		out = append(out, name)
	}
	return out, nil
}

func (db *fakeDatabase) RunCommand(_ context.Context, cmd map[string]any) ([]byte, error) {
	db.mu.Lock()
	db.tape = append(db.tape, recordedOp{
		Kind:     "RunCommand",
		Database: db.name,
		Command:  copyDoc(cmd),
	})
	res, err := db.RunCommandResult, db.RunCommandErr
	db.mu.Unlock()
	return res, err
}

func (db *fakeDatabase) Tape() []recordedOp {
	db.mu.Lock()
	defer db.mu.Unlock()
	cp := make([]recordedOp, len(db.tape))
	copy(cp, db.tape)
	return cp
}

type fakeCollection struct {
	parent      *fakeDatabase
	name        string
	mu          sync.Mutex
	docs        []map[string]any
	FindErr     error
	InsertErr   error
	UpdateErr   error
	ReplaceErr  error
	DeleteErr   error
	AggErr      error
	SampleErr   error
	EstCountErr error
}

func newFakeCollection(parent *fakeDatabase, name string) *fakeCollection {
	return &fakeCollection{parent: parent, name: name}
}

func (c *fakeCollection) Name() string { return c.name }

func (c *fakeCollection) EstimatedDocumentCount(_ context.Context) (int64, error) {
	if c.EstCountErr != nil {
		return 0, c.EstCountErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return int64(len(c.docs)), nil
}

func (c *fakeCollection) Find(_ context.Context, filter map[string]any, opts FindOptions) (Cursor, error) {
	c.record(recordedOp{
		Kind:       "Find",
		Database:   c.parent.name,
		Collection: c.name,
		Filter:     copyDoc(filter),
		FindOpts:   opts,
	})
	if c.FindErr != nil {
		return nil, c.FindErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return newFakeCursor(copyDocs(c.docs)), nil
}

func (c *fakeCollection) InsertOne(_ context.Context, doc map[string]any, opts WriteOptions) (InsertResult, error) {
	c.record(recordedOp{
		Kind:       "InsertOne",
		Database:   c.parent.name,
		Collection: c.name,
		Document:   copyDoc(doc),
		WriteOpts:  opts,
	})
	if c.InsertErr != nil {
		return InsertResult{}, c.InsertErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.docs = append(c.docs, copyDoc(doc))
	return InsertResult{InsertedCount: 1, InsertedID: doc["_id"]}, nil
}

func (c *fakeCollection) UpdateOne(_ context.Context, filter map[string]any, update map[string]any, opts WriteOptions) (UpdateResult, error) {
	c.record(recordedOp{
		Kind:       "UpdateOne",
		Database:   c.parent.name,
		Collection: c.name,
		Filter:     copyDoc(filter),
		Update:     copyDoc(update),
		WriteOpts:  opts,
	})
	if c.UpdateErr != nil {
		return UpdateResult{}, c.UpdateErr
	}

	return UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
}

func (c *fakeCollection) ReplaceOne(_ context.Context, filter map[string]any, replacement map[string]any, opts WriteOptions) (UpdateResult, error) {
	c.record(recordedOp{
		Kind:       "ReplaceOne",
		Database:   c.parent.name,
		Collection: c.name,
		Filter:     copyDoc(filter),
		Document:   copyDoc(replacement),
		WriteOpts:  opts,
	})
	if c.ReplaceErr != nil {
		return UpdateResult{}, c.ReplaceErr
	}
	return UpdateResult{MatchedCount: 1, ModifiedCount: 1}, nil
}

func (c *fakeCollection) DeleteOne(_ context.Context, filter map[string]any, opts WriteOptions) (DeleteResult, error) {
	c.record(recordedOp{
		Kind:       "DeleteOne",
		Database:   c.parent.name,
		Collection: c.name,
		Filter:     copyDoc(filter),
		WriteOpts:  opts,
	})
	if c.DeleteErr != nil {
		return DeleteResult{}, c.DeleteErr
	}
	return DeleteResult{DeletedCount: 1}, nil
}

func (c *fakeCollection) Aggregate(_ context.Context, pipeline []map[string]any, opts AggregateOptions) (Cursor, error) {
	c.record(recordedOp{
		Kind:       "Aggregate",
		Database:   c.parent.name,
		Collection: c.name,
		Pipeline:   copyPipeline(pipeline),
		AggOpts:    opts,
	})
	if c.AggErr != nil {
		return nil, c.AggErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return newFakeCursor(copyDocs(c.docs)), nil
}

func (c *fakeCollection) Sample(_ context.Context, size int) (Cursor, error) {
	c.record(recordedOp{
		Kind:       "Sample",
		Database:   c.parent.name,
		Collection: c.name,
		SampleSize: size,
	})
	if c.SampleErr != nil {
		return nil, c.SampleErr
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	limit := size
	if limit > len(c.docs) {
		limit = len(c.docs)
	}
	return newFakeCursor(copyDocs(c.docs[:limit])), nil
}

func (c *fakeCollection) Seed(docs ...map[string]any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, d := range docs {
		c.docs = append(c.docs, copyDoc(d))
	}
}

func (c *fakeCollection) record(op recordedOp) {
	c.parent.mu.Lock()
	c.parent.tape = append(c.parent.tape, op)
	c.parent.mu.Unlock()
}

type fakeCursor struct {
	docs     []map[string]any
	idx      int
	ErrAfter error
	closed   bool
	id       int64
}

var fakeCursorIDCounter atomic.Int64

func newFakeCursor(docs []map[string]any) *fakeCursor {
	return &fakeCursor{
		docs: docs,
		idx:  -1,
		id:   fakeCursorIDCounter.Add(1),
	}
}

func (c *fakeCursor) Next(_ context.Context) bool {
	c.idx++
	return c.idx < len(c.docs)
}

func (c *fakeCursor) Decode() (map[string]any, error) {
	if c.idx < 0 || c.idx >= len(c.docs) {
		return nil, nil
	}
	return copyDoc(c.docs[c.idx]), nil
}

func (c *fakeCursor) Err() error { return c.ErrAfter }

func (c *fakeCursor) Close(_ context.Context) error {
	c.closed = true
	return nil
}

func (c *fakeCursor) ID() int64 { return c.id }

func copyDoc(doc map[string]any) map[string]any {
	if doc == nil {
		return nil
	}
	out := make(map[string]any, len(doc))
	for k, v := range doc {
		out[k] = v
	}
	return out
}

func copyDocs(docs []map[string]any) []map[string]any {
	if docs == nil {
		return nil
	}
	out := make([]map[string]any, len(docs))
	for i, d := range docs {
		out[i] = copyDoc(d)
	}
	return out
}

func copyPipeline(pipeline []map[string]any) []map[string]any {
	if pipeline == nil {
		return nil
	}
	out := make([]map[string]any, len(pipeline))
	for i, s := range pipeline {
		out[i] = copyDoc(s)
	}
	return out
}

var _ Driver = (*fakeDriver)(nil)
var _ Client = (*fakeClient)(nil)
var _ Database = (*fakeDatabase)(nil)
var _ Collection = (*fakeCollection)(nil)
var _ Cursor = (*fakeCursor)(nil)

func TestFakeDriver_BasicRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	d := &fakeDriver{}
	client, err := d.Open(ctx, MongoConfig{Database: "test"})
	if err != nil {
		t.Fatalf("Open: unexpected error: %v", err)
	}
	if client == nil {
		t.Fatal("Open: returned nil Client")
	}
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping: unexpected error: %v", err)
	}

	db := client.Database("test")
	coll := db.Collection("orders")

	doc := map[string]any{"_id": "o1", "amount": 42}
	ir, err := coll.InsertOne(ctx, doc, WriteOptions{})
	if err != nil {
		t.Fatalf("InsertOne: unexpected error: %v", err)
	}
	if ir.InsertedCount != 1 {
		t.Errorf("InsertedCount = %d, want 1", ir.InsertedCount)
	}

	count, err := coll.EstimatedDocumentCount(ctx)
	if err != nil {
		t.Fatalf("EstimatedDocumentCount: unexpected error: %v", err)
	}
	if count != 1 {
		t.Errorf("count = %d, want 1", count)
	}

	cur, err := coll.Find(ctx, map[string]any{"_id": "o1"}, FindOptions{})
	if err != nil {
		t.Fatalf("Find: unexpected error: %v", err)
	}
	defer cur.Close(ctx)
	if !cur.Next(ctx) {
		t.Fatal("Next: expected true, got false")
	}
	got, err := cur.Decode()
	if err != nil {
		t.Fatalf("Decode: unexpected error: %v", err)
	}
	if got["_id"] != "o1" {
		t.Errorf("Decode: _id = %v, want o1", got["_id"])
	}

	fakeDB := db.(*fakeDatabase)
	tape := fakeDB.Tape()
	if len(tape) != 2 {
		t.Fatalf("tape len = %d, want 2 (InsertOne, Find)", len(tape))
	}
	if tape[0].Kind != "InsertOne" || tape[0].Collection != "orders" {
		t.Errorf("tape[0] = %+v, want InsertOne/orders", tape[0])
	}
	if tape[1].Kind != "Find" || tape[1].Filter["_id"] != "o1" {
		t.Errorf("tape[1] = %+v, want Find filter _id=o1", tape[1])
	}

	doc["amount"] = 999
	if got["amount"] == 999 {
		t.Error("defensive copy violated: mutating caller doc altered cursor result")
	}

	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: unexpected error: %v", err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close (second): unexpected error: %v", err)
	}
}
