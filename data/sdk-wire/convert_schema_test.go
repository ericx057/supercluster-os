package sdkwire_test

import (
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

func TestSchemaRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   core.Schema
	}{
		{
			name: "empty",
			in:   core.Schema{},
		},
		{
			name: "minimal_metadata_only",
			in: core.Schema{
				TenantID:       "acme",
				SourceID:       "postgres-prod",
				AdapterID:      core.AdapterID("postgres"),
				AdapterVersion: "v0.0.0",
				SchemaVersion:  17,
				RefreshedAt:    time.Unix(1700000000, 0).UTC(),
			},
		},
		{
			name: "multiple_objects_with_columns",
			in: core.Schema{
				TenantID:       "acme",
				SourceID:       "postgres-prod",
				AdapterID:      core.AdapterID("postgres"),
				AdapterVersion: "v0.0.0",
				SchemaVersion:  42,
				RefreshedAt:    time.Unix(1700000000, 123_456_789).UTC(),
				Objects: []core.SchemaObject{
					{
						Name: "users",
						Kind: "table",
						Columns: []core.SchemaColumn{
							{Name: "id", DataType: "uuid", Nullable: false},
							{Name: "email", DataType: "text", Nullable: false},
							{Name: "deleted_at", DataType: "timestamptz", Nullable: true},
						},
					},
					{
						Name: "events",
						Kind: "table",
						Columns: []core.SchemaColumn{
							{Name: "id", DataType: "bigint", Nullable: false},
							{Name: "payload", DataType: "jsonb", Nullable: true},
						},
					},
					{
						Name:    "rollups",
						Kind:    "view",
						Columns: nil,
					},
				},
			},
		},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p, err := sdkwire.SchemaToProto(c.in)
			if err != nil {
				t.Fatalf("SchemaToProto: %v", err)
			}
			out, err := sdkwire.SchemaFromProto(p)
			if err != nil {
				t.Fatalf("SchemaFromProto: %v", err)
			}
			equalSchema(t, "round_trip", c.in, out)
		})
	}
}

func TestSchemaRefreshedAtNanoPrecision(t *testing.T) {
	t.Parallel()
	in := core.Schema{
		TenantID:    "acme",
		SourceID:    "src",
		AdapterID:   core.AdapterID("postgres"),
		RefreshedAt: time.Unix(1700000000, 999_999_999).UTC(),
	}
	p, err := sdkwire.SchemaToProto(in)
	if err != nil {
		t.Fatalf("SchemaToProto: %v", err)
	}
	out, err := sdkwire.SchemaFromProto(p)
	if err != nil {
		t.Fatalf("SchemaFromProto: %v", err)
	}
	if !out.RefreshedAt.Equal(in.RefreshedAt) {
		t.Errorf("RefreshedAt mismatch: in=%s out=%s", in.RefreshedAt, out.RefreshedAt)
	}
	if out.RefreshedAt.Nanosecond() != in.RefreshedAt.Nanosecond() {
		t.Errorf("RefreshedAt nanosecond truncated: in=%d out=%d",
			in.RefreshedAt.Nanosecond(), out.RefreshedAt.Nanosecond())
	}
}

func TestSchemaFromProtoNil(t *testing.T) {
	t.Parallel()
	_, err := sdkwire.SchemaFromProto(nil)
	if err == nil {
		t.Fatalf("SchemaFromProto(nil): expected error; got nil")
	}
}
