package audit

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type stubSink struct {
	mu   sync.Mutex
	envs []Envelope
}

func (s *stubSink) Append(_ context.Context, env Envelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := env
	if env.Payload != nil {
		cp.Payload = append([]byte(nil), env.Payload...)
	}
	if env.WrappedDEK != nil {
		cp.WrappedDEK = append([]byte(nil), env.WrappedDEK...)
	}
	s.envs = append(s.envs, cp)
	return nil
}

func (s *stubSink) snapshot() []Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Envelope, len(s.envs))
	copy(out, s.envs)
	return out
}

func newTestWriter(sink *stubSink) Writer {
	return NewChainWriter(sink, NewContentScanner(), newNoopEncryptor())
}

func sampleIntent() DataIntentEvent {
	return DataIntentEvent{
		EventID:        "01HXAA000000000000000000IN",
		TenantID:       "tenant-a",
		PrincipalID:    "svc-orchestrator",
		SourceID:       "src-1",
		AdapterID:      core.AdapterID("noop"),
		AdapterVersion: "0.0.1",
		Operation:      "select",
		Target:         "orders",
		PolicyVersion:  42,
		QueryHash:      "sha256:" + strings.Repeat("0", 64),
		Timestamp:      time.Date(2026, 5, 11, 0, 0, 0, 0, time.UTC),
	}
}

func sampleResult() DataResultEvent {
	return DataResultEvent{
		EventID:        "01HXAA000000000000000000RS",
		IntentEventID:  "01HXAA000000000000000000IN",
		TenantID:       "tenant-a",
		PrincipalID:    "svc-orchestrator",
		SourceID:       "src-1",
		AdapterID:      core.AdapterID("noop"),
		AdapterVersion: "0.0.1",
		Operation:      "select",
		Target:         "orders",
		Code:           core.OK,
		RowsScanned:    100,
		RowsReturned:   10,
		BytesReturned:  1024,
		LatencyMs:      2.5,
		Timestamp:      time.Date(2026, 5, 11, 0, 0, 1, 0, time.UTC),
	}
}

func sampleDenied() DataDeniedEvent {
	return DataDeniedEvent{
		EventID:      "01HXAA000000000000000000DN",
		TenantID:     "tenant-a",
		PrincipalID:  "svc-orchestrator",
		SourceID:     "src-1",
		AdapterID:    core.AdapterID("noop"),
		Operation:    "delete",
		Target:       "orders",
		Reason:       core.PERMISSION_DENIED,
		PolicyRuleID: "rule-deny-delete",
		Timestamp:    time.Date(2026, 5, 11, 0, 0, 2, 0, time.UTC),
	}
}

func TestWriter_WriteIntentEmitsEnvelopeToSink(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink)
	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	if envs[0].Topic != TopicDataIntent {
		t.Fatalf("expected topic=%s, got %s", TopicDataIntent, envs[0].Topic)
	}
	if envs[0].Tenant != "tenant-a" {
		t.Fatalf("expected tenant=tenant-a, got %s", envs[0].Tenant)
	}
}

func TestWriter_WriteResultEmitsEnvelopeToSink(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink)
	if err := w.WriteResult(context.Background(), sampleResult()); err != nil {
		t.Fatalf("WriteResult: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	if envs[0].Topic != TopicDataResult {
		t.Fatalf("expected topic=%s, got %s", TopicDataResult, envs[0].Topic)
	}
}

func TestWriter_WriteDeniedEmitsEnvelopeToSink(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink)
	if err := w.WriteDenied(context.Background(), sampleDenied()); err != nil {
		t.Fatalf("WriteDenied: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	if envs[0].Topic != TopicDataDenied {
		t.Fatalf("expected topic=%s, got %s", TopicDataDenied, envs[0].Topic)
	}
}

func TestWriter_ScannerFailureShortCircuits(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink)
	bad := sampleIntent()
	bad.PrincipalID = canaryEmail
	err := w.WriteIntent(context.Background(), bad)
	if err == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR, got %s", ce.Code)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Fatalf("expected zero appends on scanner failure, got %d", len(envs))
	}
}

func TestJobAuditWriter_AnchorAndSeal(t *testing.T) {
	t.Parallel()
	sink := NewInMemSink()
	signer := NewHMACEnvelopeSigner(testKey32(0x10))
	w := NewChainWriter(sink, NewContentScanner(), newNoopEncryptor(), WithSigner(signer)).(JobAuditWriter)

	now := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)
	anchor := CleanJobAnchorEvent{
		EventID:        "ev-anchor-1",
		JobID:          "job-1",
		TenantID:       "tenant-a",
		Source:         "crm",
		Target:         "people",
		RulesetName:    "std",
		RulesetVersion: 3,
		Strategy:       "shadow",
		Mode:           "apply",
		ScopeDigest:    "sha256:" + strings.Repeat("a", 64),
		StartSeq:       10,
		Timestamp:      now,
	}
	seal := CleanJobSealEvent{
		EventID:            "ev-seal-1",
		JobID:              "job-1",
		TenantID:           "tenant-a",
		SubChainRoot:       "sha256:" + strings.Repeat("b", 64),
		ChunkCount:         5,
		Applied:            100,
		QuarantineCount:    2,
		Reconciled:         true,
		QualityDeltaDigest: "sha256:" + strings.Repeat("c", 64),
		EndSeq:             50,
		Timestamp:          now.Add(time.Minute),
	}

	if err := w.WriteCleanJobAnchor(context.Background(), anchor); err != nil {
		t.Fatalf("WriteCleanJobAnchor: %v", err)
	}
	if err := w.WriteCleanJobSeal(context.Background(), seal); err != nil {
		t.Fatalf("WriteCleanJobSeal: %v", err)
	}

	envs := sink.All()
	if len(envs) != 2 {
		t.Fatalf("expected 2 envelopes, got %d", len(envs))
	}
	if envs[0].Topic != TopicCleanJobAnchor {
		t.Fatalf("envelope[0] topic: want %s, got %s", TopicCleanJobAnchor, envs[0].Topic)
	}
	if envs[1].Topic != TopicCleanJobSeal {
		t.Fatalf("envelope[1] topic: want %s, got %s", TopicCleanJobSeal, envs[1].Topic)
	}
	if len(envs[0].MAC) == 0 {
		t.Fatal("envelope[0] MAC must be non-empty")
	}
	if len(envs[1].MAC) == 0 {
		t.Fatal("envelope[1] MAC must be non-empty")
	}
}

func TestWriter_EncryptorIntegration(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	enc, err := newCipherEncryptor(deterministicMEK())
	if err != nil {
		t.Fatalf("newCipherEncryptor: %v", err)
	}
	w := NewChainWriter(sink, NewContentScanner(), enc)
	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	pay := envs[0].Payload
	if len(pay) == 0 {
		t.Fatal("ciphertext was empty")
	}
	for _, needle := range []string{
		"01HXAA000000000000000000IN",
		"svc-orchestrator",
		"select",
		"orders",
	} {
		if bytes.Contains(pay, []byte(needle)) {
			t.Errorf("ciphertext contains plaintext substring %q", needle)
		}
	}
	if len(envs[0].WrappedDEK) == 0 {
		t.Fatal("cipher writer produced no wrapped DEK")
	}
}
