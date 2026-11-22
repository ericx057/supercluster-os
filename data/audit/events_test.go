package audit

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestEvents_AreJSONMarshalable(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC)

	t.Run("DataIntent", func(t *testing.T) {
		t.Parallel()
		in := DataIntentEvent{
			EventID:        "01HXAA000000000000000000IN",
			TenantID:       "tenant-a",
			PrincipalID:    "svc-orchestrator",
			SourceID:       "src-1",
			AdapterID:      core.AdapterID("noop"),
			AdapterVersion: "0.0.1",
			Operation:      "select",
			Target:         "orders",
			IdempotencyKey: "",
			PolicyVersion:  42,
			QueryHash:      "sha256:" + strings.Repeat("0", 64),
			Timestamp:      now,
		}
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out DataIntentEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})

	t.Run("DataResult", func(t *testing.T) {
		t.Parallel()
		in := DataResultEvent{
			EventID:         "01HXAA000000000000000000RS",
			IntentEventID:   "01HXAA000000000000000000IN",
			TenantID:        "tenant-a",
			PrincipalID:     "svc-orchestrator",
			SourceID:        "src-1",
			AdapterID:       core.AdapterID("noop"),
			AdapterVersion:  "0.0.1",
			Operation:       "select",
			Target:          "orders",
			Code:            core.OK,
			Retryable:       false,
			RowsScanned:     100,
			RowsReturned:    10,
			BytesReturned:   1024,
			ColumnsRedacted: []string{"email"},
			RowsDropped:     0,
			LatencyMs:       2.5,
			Timestamp:       now,
		}
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out DataResultEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})

	t.Run("DataDenied", func(t *testing.T) {
		t.Parallel()
		in := DataDeniedEvent{
			EventID:      "01HXAA000000000000000000DN",
			TenantID:     "tenant-a",
			PrincipalID:  "svc-orchestrator",
			SourceID:     "src-1",
			AdapterID:    core.AdapterID("noop"),
			Operation:    "delete",
			Target:       "orders",
			Reason:       core.PERMISSION_DENIED,
			PolicyRuleID: "rule-deny-delete",
			Timestamp:    now,
		}
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out DataDeniedEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})

	t.Run("RedactionKeyRotated", func(t *testing.T) {
		t.Parallel()
		in := RedactionKeyRotatedEvent{
			EventID:    "01HXAA000000000000000000KR",
			TenantID:   "tenant-a",
			OldVersion: 4,
			NewVersion: 5,
			Timestamp:  now,
		}
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out RedactionKeyRotatedEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})
}

func TestEvents_NoExportedAnyField(t *testing.T) {
	t.Parallel()
	types := []reflect.Type{
		reflect.TypeOf(DataIntentEvent{}),
		reflect.TypeOf(DataResultEvent{}),
		reflect.TypeOf(DataDeniedEvent{}),
		reflect.TypeOf(RedactionKeyRotatedEvent{}),
		reflect.TypeOf(CleanApplyEvent{}),
		reflect.TypeOf(ColumnChange{}),
		reflect.TypeOf(CleanJobAnchorEvent{}),
		reflect.TypeOf(CleanJobSealEvent{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			switch {
			case f.Type.Kind() == reflect.Interface:
				t.Errorf("%s.%s: interface field allows arbitrary value leak", typ.Name(), f.Name)
			case f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8:
				t.Errorf("%s.%s: []byte field allows raw payload leak", typ.Name(), f.Name)
			}
		}
	}
}

func TestEvents_TimestampIsImmutable(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 5, 11, 12, 34, 56, 789000000, time.UTC)
	in := DataIntentEvent{
		EventID:   "01HXAA000000000000000000IN",
		TenantID:  "tenant-a",
		Timestamp: ts,
		Operation: "select",
		Target:    "orders",
		QueryHash: "sha256:" + strings.Repeat("0", 64),
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out DataIntentEvent
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !out.Timestamp.Equal(ts) {
		t.Fatalf("timestamp drift: got %v want %v", out.Timestamp, ts)
	}
}

func TestEvents_AllFieldsHaveJSONTag(t *testing.T) {
	t.Parallel()
	types := []reflect.Type{
		reflect.TypeOf(DataIntentEvent{}),
		reflect.TypeOf(DataResultEvent{}),
		reflect.TypeOf(DataDeniedEvent{}),
		reflect.TypeOf(RedactionKeyRotatedEvent{}),
		reflect.TypeOf(CleanApplyEvent{}),
		reflect.TypeOf(ColumnChange{}),
		reflect.TypeOf(CleanJobAnchorEvent{}),
		reflect.TypeOf(CleanJobSealEvent{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			tag := f.Tag.Get("json")
			if tag == "" {
				t.Errorf("%s.%s: missing json tag", typ.Name(), f.Name)
			}
		}
	}
}

func TestCleanApplyEvent_RoundTrip(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	in := CleanApplyEvent{
		EventID: "ev-clean-1", TenantID: "tenant-a", Source: "crm", Target: "people",
		RulesetName: "r", RulesetVersion: 7, PolicyVersion: 3, Strategy: "shadow",
		Applied: 2, SkippedFresh: 1, Unchanged: 3, QuarantineCount: 1,
		ColumnChanges: []ColumnChange{{Column: "email", Count: 2}},
		BeforeRowHash: "sha256:" + strings.Repeat("a", 64),
		AfterRowHash:  "sha256:" + strings.Repeat("b", 64),
		Timestamp:     now,
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out CleanApplyEvent
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
	}
}

func TestWriteCleanApply_ScannerAcceptsCleanEvent(t *testing.T) {
	sink := NewInMemSink()
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor()).(CleanApplyWriter)
	ev := CleanApplyEvent{
		EventID: "ev-clean-1", TenantID: "tenant-a", Source: "crm", Target: "people",
		RulesetName: "r", RulesetVersion: 7, Strategy: "shadow",
		ColumnChanges: []ColumnChange{{Column: "email", Count: 2}},
		BeforeRowHash: "sha256:" + strings.Repeat("a", 64),
		AfterRowHash:  "sha256:" + strings.Repeat("b", 64),
		Timestamp:     time.Unix(0, 0).UTC(),
	}
	if err := w.WriteCleanApply(context.Background(), ev); err != nil {
		t.Fatalf("clean event must pass the scanner: %v", err)
	}
	if n := len(sink.ByTenant("tenant-a")); n != 1 {
		t.Fatalf("want 1 envelope, got %d", n)
	}
}

func TestWriteCleanApply_ScannerRejectsLeak(t *testing.T) {
	sink := NewInMemSink()
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor()).(CleanApplyWriter)
	ev := CleanApplyEvent{
		EventID: "ev-clean-2", TenantID: "tenant-a", Source: "crm", Target: "people",
		RulesetName: "r", RulesetVersion: 7, Strategy: "shadow",
		BeforeRowHash: strings.Repeat("a", 64),
		Timestamp:     time.Unix(0, 0).UTC(),
	}
	if err := w.WriteCleanApply(context.Background(), ev); err == nil {
		t.Fatal("unprefixed 64-hex digest must trip the scanner")
	}
	if n := len(sink.ByTenant("tenant-a")); n != 0 {
		t.Fatalf("rejected event must not reach the sink, got %d", n)
	}
}

func TestCleanJobAnchorEvent_RoundTrip(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	in := CleanJobAnchorEvent{
		EventID:        "ev-anchor-1",
		JobID:          "job-abc",
		TenantID:       "tenant-a",
		Source:         "crm",
		Target:         "people",
		RulesetName:    "r",
		RulesetVersion: 7,
		Strategy:       "shadow",
		Mode:           "apply",
		ScopeDigest:    "sha256:" + strings.Repeat("c", 64),
		StartSeq:       1,
		Timestamp:      now,
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out CleanJobAnchorEvent
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
	}
	if !strings.HasPrefix(out.ScopeDigest, "sha256:") {
		t.Errorf("ScopeDigest must have sha256: prefix, got %q", out.ScopeDigest)
	}
}

func TestCleanJobSealEvent_RoundTrip(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	in := CleanJobSealEvent{
		EventID:            "ev-seal-1",
		JobID:              "job-abc",
		TenantID:           "tenant-a",
		SubChainRoot:       "sha256:" + strings.Repeat("d", 64),
		ChunkCount:         10,
		Applied:            80,
		QuarantineCount:    2,
		Reconciled:         true,
		QualityDeltaDigest: "sha256:" + strings.Repeat("e", 64),
		EndSeq:             42,
		Timestamp:          now,
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out CleanJobSealEvent
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
	}
	if !strings.HasPrefix(out.SubChainRoot, "sha256:") {
		t.Errorf("SubChainRoot must have sha256: prefix, got %q", out.SubChainRoot)
	}
	if !strings.HasPrefix(out.QualityDeltaDigest, "sha256:") {
		t.Errorf("QualityDeltaDigest must have sha256: prefix, got %q", out.QualityDeltaDigest)
	}
}
