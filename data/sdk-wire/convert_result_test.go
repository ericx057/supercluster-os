package sdkwire_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

func TestResultRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   core.Result
	}{
		{
			name: "empty",
			in:   core.Result{},
		},
		{
			name: "metadata_only",
			in: core.Result{
				ResultID:       "res-001",
				AdapterID:      "postgres",
				AdapterVersion: "v0.0.0",
				RowCount:       1234,
				BytesRead:      8 * 1024 * 1024,
				Cursor:         "next-page-token",
				Truncated:      true,
				Consistency:    core.ConsistencyStrong,
			},
		},
		{
			name: "redacted_with_columns_and_sha256",
			in: core.Result{
				ResultID:       "res-002",
				AdapterID:      "mongo",
				AdapterVersion: "v0.0.0",
				RowCount:       42,
				BytesRead:      4096,
				ContentSHA256:  "f3b1c0d9e7a25b4d6c8a0e1f7c9b6d3a8e0f1d2c5b4a3c2d1e0f9a8b7c6d5e4f",
				Redacted:       true,
				RedactedColumns: []string{
					"ssn",
					"credit_card",
					"email",
				},
				Consistency: core.ConsistencyEventual,
			},
		},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p, err := sdkwire.ResultToProto(c.in)
			if err != nil {
				t.Fatalf("ResultToProto: %v", err)
			}
			out, err := sdkwire.ResultFromProto(p)
			if err != nil {
				t.Fatalf("ResultFromProto: %v", err)
			}
			equalResult(t, "round_trip", c.in, out)
			if out.ContentSHA256 != c.in.ContentSHA256 {
				t.Errorf("content_sha256 mismatch: in=%q out=%q",
					c.in.ContentSHA256, out.ContentSHA256)
			}
		})
	}
}

func TestResultFromProtoNil(t *testing.T) {
	t.Parallel()
	_, err := sdkwire.ResultFromProto(nil)
	if err == nil {
		t.Fatalf("ResultFromProto(nil): expected error; got nil")
	}
}

func TestResultHasNoRowData(t *testing.T) {
	t.Parallel()
	rt := reflect.TypeOf(sdkwire.Result{})
	banned := []string{
		"Rows",
		"Records",
		"Body",
		"Payload",
		"Items",
		"Documents",
	}
	allowedSubstring := map[string]bool{
		"RowCount":        true,
		"BytesRead":       true,
		"ContentSha256":   true,
		"RedactedColumns": true,
	}
	for i := 0; i < rt.NumField(); i++ {
		fld := rt.Field(i)
		for _, b := range banned {
			if fld.Name == b {
				t.Errorf("Result has row-data field %q; metadata-only contract violated",
					fld.Name)
			}
		}
		lower := strings.ToLower(fld.Name)
		if (strings.Contains(lower, "data") || strings.Contains(lower, "value")) &&
			!allowedSubstring[fld.Name] && fld.Name != "" {
			t.Errorf("Result field %q contains a suspicious row-data substring; "+
				"metadata-only contract violated", fld.Name)
		}
	}
}
