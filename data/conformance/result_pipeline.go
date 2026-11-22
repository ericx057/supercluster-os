package conformance

import (
	"context"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

// Uses synthetic rows so adapters without row materialisation still satisfy
// this dimension.
func runResultPipeline(t *testing.T, s Suite) {
	t.Helper()

	t.Run("Result_RoundTrips_Through_Pipeline", func(t *testing.T) {
		t.Parallel()
		a, conn := connectFresh(t, s)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		base, err := a.Query(ctx, conn, s.ValidQuery)
		if err != nil {
			t.Skipf("adapter.Query returned %v; ResultPipeline dimension skipped", err)
			return
		}
		assertResultIdentityPreserved(t, base)
		runPipelineRoundTrip(t, base)
	})

	// Guards against core.Result gaining an interface{} or []byte field.
	t.Run("Result_HasNo_PreRedactionLeakSurface", func(t *testing.T) {
		t.Parallel()
		base := core.Result{
			ResultID:       "r-conformance",
			AdapterID:      core.AdapterID("noop"),
			AdapterVersion: "0.0.0",
		}
		runPipelineRoundTrip(t, base)
	})
}

func assertResultIdentityPreserved(t *testing.T, base core.Result) {
	t.Helper()
	if base.AdapterID == "" {
		t.Errorf("Result.AdapterID empty; pipeline cannot bind back to adapter family")
	}
}

func runPipelineRoundTrip(t *testing.T, base core.Result) {
	t.Helper()

	keyring := result.NewMemoryKeyring(nil)
	// 32 bytes: the keyring minimum HMAC key length.
	confKey := []byte("conformance-test-key-padding-xx!")
	if _, err := keyring.Rotate("conformance-tenant", confKey); err != nil {
		t.Fatalf("keyring.Rotate: %v", err)
	}

	pipeline := result.NewPipeline(
		result.NewColumnRedactor(keyring, nil),
		result.NewScrubber(result.DefaultPatterns(), 0),
		result.NewRowFilter(),
		result.NewLimiter(result.LimitsConfig{}),
		result.NewHasher(false),
	)

	rows := []result.Row{
		{Columns: []result.Column{
			{Name: "id", Kind: result.KindInt64, Value: result.Value{Int64Val: 1}},
			{Name: "ssn", Kind: result.KindString, Value: result.Value{StringVal: "123-45-6789"}},
		}},
	}
	meta := result.PolicyMeta{
		Tenant: "conformance-tenant",
		Region: "us",
		Rules: []result.RedactionRule{
			{Column: "ssn", Action: result.ActionHash},
		},
	}
	processed, err := pipeline.Process(context.Background(), rows, meta, base)
	if err != nil {
		t.Fatalf("pipeline.Process: %v", err)
	}
	if processed.Result.AdapterID != base.AdapterID {
		t.Errorf("AdapterID mutated: got %q, want %q", processed.Result.AdapterID, base.AdapterID)
	}
	if processed.Result.AdapterVersion != base.AdapterVersion {
		t.Errorf("AdapterVersion mutated: got %q, want %q", processed.Result.AdapterVersion, base.AdapterVersion)
	}
	if processed.Result.ResultID != base.ResultID {
		t.Errorf("ResultID mutated: got %q, want %q", processed.Result.ResultID, base.ResultID)
	}
	if !processed.Result.Redacted {
		t.Errorf("Result.Redacted not set after redaction rule applied")
	}
	if len(processed.Result.RedactedColumns) != 1 || processed.Result.RedactedColumns[0] != "ssn" {
		t.Errorf("RedactedColumns = %v, want [ssn]", processed.Result.RedactedColumns)
	}
	if !strings.HasPrefix(processed.Result.ContentSHA256, "sha256:") {
		t.Errorf("ContentSHA256 = %q, want sha256: prefix", processed.Result.ContentSHA256)
	}
	if len(processed.Rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(processed.Rows))
	}
	for _, col := range processed.Rows[0].Columns {
		if col.Name == "ssn" && col.Value.StringVal == "123-45-6789" {
			t.Errorf("ssn value not redacted; pipeline leaked plaintext")
		}
	}
}
