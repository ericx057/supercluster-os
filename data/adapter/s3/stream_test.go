package s3_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

type streamTestDriver struct {
	*FakeDriver
}

func newStreamTestDriver() *streamTestDriver {
	return &streamTestDriver{FakeDriver: NewFakeDriver()}
}

func mustConnectStream(t *testing.T, d *streamTestDriver, bucket, prefix string, key string, body []byte) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	d.RegisterBucket(s3pkg.BucketSpec{
		Name: bucket,
		Objects: map[string]any{
			key: FakeObject{Body: body},
		},
	})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), validConfig(bucket, prefix))
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func TestStream_BelowThreshold_FeatureDisabled(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	body := bytes.Repeat([]byte("a"), 100)
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/small.bin", body)
	defer a.Close(conn)

	q := core.Query{Operation: core.OperationSelect, Target: "my-bucket/data/small.bin"}
	_, err := a.Stream(context.Background(), conn, q)
	if err == nil {
		t.Fatal("expected FEATURE_DISABLED")
	}
	var ce *core.Error
	if !errorsAs(err, &ce) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.FEATURE_DISABLED {
		t.Errorf("Code = %v, want FEATURE_DISABLED", ce.Code)
	}
	if !strings.Contains(ce.Message, "s3_stream_below_threshold") {
		t.Errorf("Message = %q, want s3_stream_below_threshold", ce.Message)
	}
}

func TestStream_AboveThreshold_StreamsToCompletion(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	body := bytes.Repeat([]byte("z"), 2*1024*1024)
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/big.bin", body)
	defer a.Close(conn)

	stream, err := a.Stream(context.Background(), conn, core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/data/big.bin",
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()

	chunks := 0
	for stream.Next(context.Background()) {
		chunks++
		if chunks > 100 {
			t.Fatal("runaway chunk count")
		}
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("stream Err: %v", err)
	}
	if chunks == 0 {
		t.Errorf("chunks = 0, want at least 1")
	}
}

func TestStream_RowReader_OffsetAndChunk(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	body := bytes.Repeat([]byte("z"), 2*1024*1024)
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/big.bin", body)
	defer a.Close(conn)

	stream, err := a.Stream(context.Background(), conn, core.Query{Operation: core.OperationSelect, Target: "my-bucket/data/big.bin"})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer stream.Close()
	r, ok := stream.(core.RowReader)
	if !ok {
		t.Fatalf("%T does not implement core.RowReader", stream)
	}
	var next int64
	for stream.Next(context.Background()) {
		row := r.Row()
		data, _ := row[1].([]byte)
		if row[0] != next || len(data) == 0 || !bytes.Equal(data, body[next:next+int64(len(data))]) {
			t.Fatalf("row = (%v, %d bytes), want offset %d", row[0], len(data), next)
		}
		next += int64(len(data))
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if got := r.Columns(); len(got) != 2 || got[0] != "offset" || got[1] != "data" {
		t.Fatalf("Columns = %v", got)
	}
	if next != int64(len(body)) {
		t.Fatalf("streamed %d bytes, want %d", next, len(body))
	}
}

func TestStream_EgressRecorded(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	body := bytes.Repeat([]byte("e"), 2*1024*1024)
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/e.bin", body)
	defer a.Close(conn)

	stream, _ := a.Stream(context.Background(), conn, core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/data/e.bin",
	})
	defer stream.Close()

	for stream.Next(context.Background()) {
	}
	var total int64
	for _, v := range a.Egress().Snapshot() {
		total += v
	}
	if total < int64(len(body)) {
		t.Errorf("egress total = %d, want >= %d", total, len(body))
	}
}

func TestStream_Close_Idempotent(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	body := bytes.Repeat([]byte("c"), 2*1024*1024)
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/c.bin", body)
	defer a.Close(conn)

	stream, _ := a.Stream(context.Background(), conn, core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/data/c.bin",
	})
	if err := stream.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if stream.Next(context.Background()) {
		t.Error("Next after Close should return false")
	}
}

func TestStream_PrefixDenied(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	body := bytes.Repeat([]byte("p"), 2*1024*1024)
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/p.bin", body)
	defer a.Close(conn)

	_, err := a.Stream(context.Background(), conn, core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/secret/p.bin",
	})
	if err == nil {
		t.Fatal("expected PERMISSION_DENIED")
	}
	var ce *core.Error
	if !errorsAs(err, &ce) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("Code = %v, want PERMISSION_DENIED", ce.Code)
	}
}

func TestStream_ForeignConnection(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	a, _ := mustConnectStream(t, d, "my-bucket", "data/", "data/x.bin", bytes.Repeat([]byte("x"), 2*1024*1024))

	_, err := a.Stream(context.Background(), fakeForeignConn{}, core.Query{
		Operation: core.OperationSelect,
		Target:    "my-bucket/data/x.bin",
	})
	if err == nil {
		t.Fatal("expected INVALID_QUERY")
	}
	var ce *core.Error
	if !errorsAs(err, &ce) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestStream_NonSelectOp_InvalidQuery(t *testing.T) {
	t.Parallel()
	d := newStreamTestDriver()
	a, conn := mustConnectStream(t, d, "my-bucket", "data/", "data/n.bin", bytes.Repeat([]byte("n"), 2*1024*1024))
	defer a.Close(conn)

	_, err := a.Stream(context.Background(), conn, core.Query{
		Operation: core.OperationScan,
		Target:    "my-bucket/data/n.bin",
	})
	if err == nil {
		t.Fatal("expected INVALID_QUERY")
	}
}

func errorsAs(err error, target **core.Error) bool {
	for err != nil {
		if ce, ok := err.(*core.Error); ok {
			*target = ce
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

var (
	_ = io.EOF
	_ sync.Mutex
)
