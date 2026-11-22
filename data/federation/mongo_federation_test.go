package federation

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/adapter/mongodb"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

type mongoDocsDriver struct{ docs []map[string]any }

func (d *mongoDocsDriver) Open(context.Context, mongodb.MongoConfig) (mongodb.Client, error) {
	return mongoDocsClient{d}, nil
}

type mongoDocsClient struct{ d *mongoDocsDriver }

func (c mongoDocsClient) Database(string) mongodb.Database     { return mongoDocsDB{c.d} }
func (mongoDocsClient) Ping(context.Context) error             { return nil }
func (mongoDocsClient) Close(context.Context) error            { return nil }
func (mongoDocsClient) StartSession() (mongodb.Session, error) { return nil, errors.New("unused") }

type mongoDocsDB struct{ d *mongoDocsDriver }

func (db mongoDocsDB) Collection(name string) mongodb.Collection { return mongoDocsColl{d: db.d} }
func (mongoDocsDB) ListCollectionNames(context.Context) ([]string, error) {
	return nil, nil
}
func (mongoDocsDB) RunCommand(context.Context, map[string]any) ([]byte, error) { return nil, nil }

type mongoDocsColl struct {
	mongodb.Collection
	d *mongoDocsDriver
}

func (c mongoDocsColl) Find(context.Context, map[string]any, mongodb.FindOptions) (mongodb.Cursor, error) {
	return &mongoDocsCursor{docs: c.d.docs, i: -1}, nil
}

type mongoDocsCursor struct {
	docs []map[string]any
	i    int
}

func (c *mongoDocsCursor) Next(context.Context) bool       { c.i++; return c.i < len(c.docs) }
func (c *mongoDocsCursor) Decode() (map[string]any, error) { return c.docs[c.i], nil }
func (c *mongoDocsCursor) Err() error                      { return nil }
func (c *mongoDocsCursor) Close(context.Context) error     { return nil }
func (c *mongoDocsCursor) ID() int64                       { return 0 }

type nopMongoObserver struct{}

func (nopMongoObserver) RecordOp(context.Context, base.OpInfo) {}
func (nopMongoObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}
func (nopMongoObserver) Log(context.Context, base.LogLevel, string, map[string]string) {}

type nopMongoSandbox struct{}

func (nopMongoSandbox) Run(ctx context.Context, _ base.Budget, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

type objectID string

func (o objectID) Hex() string { return string(o) }

func mongoLegConn(t *testing.T, docs []map[string]any) (core.Adapter, core.Connection) {
	t.Helper()
	ad, err := mongodb.NewMongoDBAdapter(&mongoDocsDriver{docs: docs}, nopMongoObserver{}, nopMongoSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	conn, err := ad.Connect(context.Background(), core.ConnectionConfig{Tenant: "acme", SourceID: "crm",
		Options: map[string]string{"host": "127.0.0.1", "database": "docs_db", "allow_scan": "true"}})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return ad, conn
}

func TestExecuteLeg_MongoTenantIsolation(t *testing.T) {
	docs := []map[string]any{
		{"_id": objectID("a1"), "title": "mine", "tenant": "acme"},
		{"_id": objectID("g1"), "title": "theirs", "tenant": "globex"},
		{"_id": objectID("n1"), "title": "untagged"},
		{"_id": objectID("x1"), "title": "shared", "tenant": []any{"acme", "globex"}},
		{"_id": objectID("a2"), "title": "mine too", "tenant": "acme"},
	}
	for _, projection := range [][]string{{"title"}, nil} {
		ad, conn := mongoLegConn(t, docs)
		gate, svc := buildGate(t, rowFilterPolicy("row['tenant'] == caller.tenant_id"))
		g := Governors{Gate: gate, Policy: svc, Enforcer: newEnforcer(t), Pipeline: testPipeline(t), Permits: testPool(t)}
		d := testDeps(&countingAdapter{})
		d.Adapter, d.Conn, d.Op = ad, conn, readOpFor("crm")
		d.Meta = result.PolicyMeta{Tenant: "acme", PolicyVersion: 1}
		leg := testLeg()
		leg.Query.Projection = projection
		lr, err := executeLeg(context.Background(), g, testPrincipal, leg, d, 100)
		if err != nil {
			t.Fatalf("projection %v: executeLeg: %v", projection, err)
		}
		var titles []string
		for _, r := range lr.Rows {
			for _, c := range r.Columns {
				if c.Name == "title" {
					titles = append(titles, c.Value.StringVal)
				}
			}
		}
		if !slices.Equal(titles, []string{"mine", "mine too"}) {
			t.Fatalf("projection %v: titles = %v, want only acme documents", projection, titles)
		}
		if projection != nil && findField(lr.Rows, "tenant") {
			t.Fatalf("projection %v: tenant column leaked", projection)
		}
	}
}

func TestDrainRows_NoRowReaderNamesSource(t *testing.T) {
	_, _, err := drainRows(context.Background(), &noReaderAdapter{}, fakeConn{}, testLeg().Query, 10, nil, "docs_db")
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED || !strings.Contains(ce.Error(), "docs_db") {
		t.Fatalf("err = %v, want FEATURE_DISABLED naming docs_db", err)
	}
}
