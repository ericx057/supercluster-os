package s3_test

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

func mustConnectIntrospect(t *testing.T, restricted bool) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	d := NewFakeDriver()
	d.RegisterBucket(s3pkg.BucketSpec{
		Name:              "my-bucket",
		SSEAlgorithm:      "aws:kms",
		SSEKMSKeyID:       "arn:aws:kms:us-east-1:111122223333:key/test-key",
		ObjectLockEnabled: true,
		DefaultLockMode:   "GOVERNANCE",
	})
	a, err := s3pkg.NewS3Adapter(d, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	var cfg core.ConnectionConfig
	if restricted {
		cfg = restrictedKMSConfig("my-bucket", "data/")
	} else {
		cfg = validConfig("my-bucket", "data/")
	}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func TestIntrospect_OneSchemaObjectPerAllowedPrefix(t *testing.T) {
	t.Parallel()
	a, conn := mustConnectIntrospect(t, false)
	defer a.Close(conn)

	schema, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if len(schema.Objects) != 1 {
		t.Fatalf("Objects = %d, want 1", len(schema.Objects))
	}
	obj := schema.Objects[0]
	if obj.Kind != "prefix" {
		t.Errorf("Kind = %q, want \"prefix\"", obj.Kind)
	}
	if obj.Name != "my-bucket/data/" {
		t.Errorf("Name = %q, want \"my-bucket/data/\"", obj.Name)
	}
	if schema.AdapterID != "s3" {
		t.Errorf("AdapterID = %q, want \"s3\"", schema.AdapterID)
	}
	if schema.TenantID != "tenant-1" {
		t.Errorf("TenantID = %q, want \"tenant-1\"", schema.TenantID)
	}
}

func TestIntrospect_SchemaObjectColumns(t *testing.T) {
	t.Parallel()
	a, conn := mustConnectIntrospect(t, true)
	defer a.Close(conn)

	schema, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	want := []string{"bucket", "prefix", "sse_mode", "kms_key_arn_present", "object_lock_enabled"}
	if len(schema.Objects) == 0 {
		t.Fatal("no objects")
	}
	got := schema.Objects[0].Columns
	if len(got) != len(want) {
		t.Errorf("Columns = %d, want %d", len(got), len(want))
	}
	for i, c := range got {
		if c.Name != want[i] {
			t.Errorf("Columns[%d].Name = %q, want %q", i, c.Name, want[i])
		}
	}
}

func TestIntrospect_NoLeakOfRawKMSARN(t *testing.T) {
	t.Parallel()
	a, conn := mustConnectIntrospect(t, true)
	defer a.Close(conn)

	schema, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	for _, obj := range schema.Objects {
		if strings.Contains(obj.Name, "arn:aws:kms") {
			t.Errorf("Object.Name leaked KMS ARN: %q", obj.Name)
		}
		for _, c := range obj.Columns {
			if strings.Contains(c.Name, "arn:aws:kms") || strings.Contains(c.DataType, "arn:aws:kms") {
				t.Errorf("Column leaked KMS ARN: %+v", c)
			}
		}
	}
}

func TestIntrospect_ForeignConnection(t *testing.T) {
	t.Parallel()
	a, _ := mustConnectIntrospect(t, false)
	_, err := a.Introspect(context.Background(), fakeForeignConn{})
	if err == nil {
		t.Fatal("expected INVALID_QUERY")
	}
}

func TestIntrospect_PopulatesIdentityFields(t *testing.T) {
	t.Parallel()
	a, conn := mustConnectIntrospect(t, false)
	defer a.Close(conn)

	schema, err := a.Introspect(context.Background(), conn)
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if schema.AdapterVersion == "" {
		t.Error("AdapterVersion empty")
	}
	if schema.RefreshedAt.IsZero() {
		t.Error("RefreshedAt zero")
	}
}
