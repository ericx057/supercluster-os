package s3_test

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

func connectRecords(t *testing.T, key string, obj FakeObject, extra map[string]string) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	d := NewFakeDriver()
	d.RegisterBucket(s3pkg.BucketSpec{Name: "rec-bucket", Objects: map[string]any{key: obj}})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	cfg := validConfig("rec-bucket", "data/")
	for k, v := range extra {
		cfg.Options[k] = v
	}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func readRecords(t *testing.T, a *s3pkg.S3Adapter, conn core.Connection, q core.Query) ([]string, [][]any, error) {
	t.Helper()
	q.Operation = core.OperationSelect
	stream, err := a.Stream(context.Background(), conn, q)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()
	r := stream.(core.RowReader)
	var rows [][]any
	for stream.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	return r.Columns(), rows, stream.Err()
}

func TestStream_NDJSONRecordsBelowThreshold(t *testing.T) {
	t.Parallel()
	body := "{\"id\":1,\"name\":\"a\"}\n\n{\"id\":2,\"name\":\"b\"}\n"
	for _, tc := range []struct{ key, ctype string }{
		{"data/x.ndjson", ""}, {"data/x.jsonl", ""}, {"data/x", "application/x-ndjson; charset=utf-8"},
	} {
		a, conn := connectRecords(t, tc.key, FakeObject{Body: []byte(body), ContentType: tc.ctype}, nil)
		cols, rows, err := readRecords(t, a, conn, core.Query{Target: "rec-bucket/" + tc.key})
		if err != nil {
			t.Fatalf("%s: Err: %v", tc.key, err)
		}
		want := [][]any{{int64(1), "a"}, {int64(2), "b"}}
		if !reflect.DeepEqual(cols, []string{"id", "name"}) || !reflect.DeepEqual(rows, want) {
			t.Fatalf("%s: cols=%v rows=%v", tc.key, cols, rows)
		}
	}
}

func TestStream_CSVRecordsHeaderColumns(t *testing.T) {
	t.Parallel()
	body := "zeta,alpha\n1,\"x,y\"\n2,z\n"
	for _, tc := range []struct{ key, ctype string }{{"data/x.csv", ""}, {"data/x", "text/csv"}} {
		a, conn := connectRecords(t, tc.key, FakeObject{Body: []byte(body), ContentType: tc.ctype}, nil)
		cols, rows, err := readRecords(t, a, conn, core.Query{Target: "rec-bucket/" + tc.key})
		if err != nil {
			t.Fatalf("%s: Err: %v", tc.key, err)
		}
		want := [][]any{{"1", "x,y"}, {"2", "z"}}
		if !reflect.DeepEqual(cols, []string{"zeta", "alpha"}) || !reflect.DeepEqual(rows, want) {
			t.Fatalf("%s: cols=%v rows=%v", tc.key, cols, rows)
		}
	}
}

func TestStream_RecordsHonourLimitAndProjection(t *testing.T) {
	t.Parallel()
	a, conn := connectRecords(t, "data/x.csv", FakeObject{Body: []byte("a,b\n1,2\n3,4\n5,6\n")}, nil)
	cols, rows, err := readRecords(t, a, conn, core.Query{Target: "rec-bucket/data/x.csv", Limit: 2, Projection: []string{"b"}})
	if err != nil {
		t.Fatalf("Err: %v", err)
	}
	if !reflect.DeepEqual(cols, []string{"b"}) || !reflect.DeepEqual(rows, [][]any{{"2"}, {"4"}}) {
		t.Fatalf("cols=%v rows=%v", cols, rows)
	}
}

func TestStream_RecordsOverRowCapRefused(t *testing.T) {
	t.Parallel()
	a, conn := connectRecords(t, "data/x.ndjson", FakeObject{Body: []byte("{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n")},
		map[string]string{"max_list": "2"})
	_, rows, err := readRecords(t, a, conn, core.Query{Target: "rec-bucket/data/x.ndjson"})
	var ce *core.Error
	if !errorsAs(err, &ce) || ce.Code != core.RESULT_TOO_LARGE || len(rows) != 2 {
		t.Fatalf("rows=%d err=%v, want 2 rows then RESULT_TOO_LARGE", len(rows), err)
	}
}

func TestStream_OversizeRecordRefused(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", 512*1024)
	for key, body := range map[string]string{
		"data/x.ndjson": "{\"a\":\"" + big + "\"}\n",
		"data/x.csv":    "a\n1\n" + big + "\n",
	} {
		a, conn := connectRecords(t, key, FakeObject{Body: []byte(body)}, nil)
		_, _, err := readRecords(t, a, conn, core.Query{Target: "rec-bucket/" + key})
		var ce *core.Error
		if !errorsAs(err, &ce) || ce.Code != core.RESULT_TOO_LARGE {
			t.Fatalf("%s: err=%v, want RESULT_TOO_LARGE", key, err)
		}
	}
}
