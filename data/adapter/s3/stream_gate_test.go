package s3_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const s3RecordsRowFilterYAML = `
schema_version: 1
agents:
  reader:
    sources:
      s3_prod:
        operations:
          - verb: read
            tables: ["my-bucket/data/t.ndjson", "my-bucket/data/t.csv", "my-bucket/data/blob.bin"]
            row_filter: "row['tenant_id'] == caller.tenant_id"
`

const s3RecordsRedactYAML = `
schema_version: 1
agents:
  reader:
    sources:
      s3_prod:
        operations:
          - verb: read
            tables: ["my-bucket/data/t.ndjson", "my-bucket/data/t.csv", "my-bucket/data/blob.bin"]
            columns:
              exclude: [ssn]
`

func gatedS3Objects() map[string]any {
	blob := make([]byte, 2<<20)
	return map[string]any{
		"data/t.ndjson": FakeObject{Body: []byte(`{"id":1,"tenant_id":"acme","ssn":"111"}` + "\n" +
			`{"id":2,"tenant_id":"other","ssn":"222"}` + "\n" + `{"id":3,"ssn":"333"}` + "\n" +
			`{"id":4,"tenant_id":"acme","ssn":"444"}` + "\n")},
		"data/t.csv":    FakeObject{Body: []byte("id,tenant_id,ssn\n1,acme,111\n2,other,222\n3,,333\n4,acme,444\n")},
		"data/blob.bin": FakeObject{Body: blob},
	}
}

func gatedS3Stream(t *testing.T, yaml, key string) (core.ResultStream, error) {
	t.Helper()
	a, conn := connectGatedS3(t, buildS3PolicyService(t, yaml, "acme", "reader"), s3Reader(), gatedS3Objects())
	t.Cleanup(func() { _ = a.Close(conn) })
	return a.Stream(context.Background(), conn, core.Query{Operation: core.OperationSelect, Target: "my-bucket/" + key})
}

func drainS3(t *testing.T, s core.ResultStream) ([]string, [][]any, error) {
	t.Helper()
	defer s.Close()
	r := s.(core.RowReader)
	var rows [][]any
	for s.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	return r.Columns(), rows, s.Err()
}

func TestStreamGate_TenantRowFilterOnRecordObjects(t *testing.T) {
	t.Parallel()
	for key, want := range map[string][][]any{
		"data/t.ndjson": {{int64(1), "111", "acme"}, {int64(4), "444", "acme"}},
		"data/t.csv":    {{"1", "acme", "111"}, {"4", "acme", "444"}},
	} {
		s, err := gatedS3Stream(t, s3RecordsRowFilterYAML, key)
		if err != nil {
			t.Fatalf("%s: Stream: %v", key, err)
		}
		_, rows, err := drainS3(t, s)
		if err != nil || !reflect.DeepEqual(rows, want) {
			t.Fatalf("%s: rows=%v err=%v, want %v", key, rows, err, want)
		}
	}
}

func TestStreamGate_RedactedColumnNeverAppearsOnRecordObjects(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"data/t.ndjson", "data/t.csv"} {
		s, err := gatedS3Stream(t, s3RecordsRedactYAML, key)
		if err != nil {
			t.Fatalf("%s: Stream: %v", key, err)
		}
		cols, rows, err := drainS3(t, s)
		if err != nil || slices.Contains(cols, "ssn") || len(rows) != 4 {
			t.Fatalf("%s: cols=%v rows=%v err=%v", key, cols, rows, err)
		}
		for _, r := range rows {
			if slices.Contains(r, any("111")) {
				t.Fatalf("%s: redacted value leaked in %v", key, r)
			}
		}
	}
}

func TestStreamGate_BlobObjectUnderDirectiveRefuses(t *testing.T) {
	t.Parallel()
	for _, yaml := range []string{s3RecordsRowFilterYAML, s3RecordsRedactYAML} {
		s, err := gatedS3Stream(t, yaml, "data/blob.bin")
		var ce *core.Error
		if s != nil || !errors.As(err, &ce) || ce.Code != core.FEATURE_DISABLED || !strings.Contains(ce.Error(), "s3_stream_blob_under_directive") {
			t.Fatalf("blob Stream = %v, %v; want FEATURE_DISABLED s3_stream_blob_under_directive", s, err)
		}
	}
}
