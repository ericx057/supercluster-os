package audit

import (
	"context"
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func writerKeys() (sealB64, mekB64 string, mek []byte) {
	seal := make([]byte, 32)
	mek = make([]byte, 32)
	for i := range seal {
		seal[i] = byte(i + 7)
		mek[i] = byte(i + 91)
	}
	return base64.StdEncoding.EncodeToString(seal), base64.StdEncoding.EncodeToString(mek), mek
}

func TestBuildWriter_FileTierRoundTripsToPlaintext(t *testing.T) {
	sealB64, mekB64, mek := writerKeys()
	path := filepath.Join(t.TempDir(), "audit.log")

	w, err := BuildWriter(SinkConfig{
		Backend:  "file",
		FilePath: path,
		SealKey:  sealB64,
		MEK:      mekB64,
		Service:  "cleanworker",
	})
	if err != nil {
		t.Fatalf("BuildWriter: %v", err)
	}

	ctx := context.Background()
	if err := w.WriteDenied(ctx, DataDeniedEvent{
		EventID:     "ev-1",
		TenantID:    "acme",
		PrincipalID: "agent-1",
		SourceID:    "crm",
		Operation:   "read",
		Target:      "customers",
		Reason:      core.PERMISSION_DENIED,
		Timestamp:   time.Now().UTC(),
	}); err != nil {
		t.Fatalf("WriteDenied: %v", err)
	}
	if c, ok := w.(interface{ Close() error }); ok {
		_ = c.Close()
	}

	envs, err := ByTenant(path, "acme")
	if err != nil {
		t.Fatalf("ByTenant: %v", err)
	}
	if len(envs) != 1 {
		t.Fatalf("read %d records, want 1", len(envs))
	}

	enc, err := NewCipherEncryptor(NewStaticMasterKey(mek))
	if err != nil {
		t.Fatalf("NewCipherEncryptor: %v", err)
	}
	plain, err := enc.DecryptEvent(ctx, envs[0].Tenant, envs[0].Payload, envs[0].WrappedDEK)
	if err != nil {
		t.Fatalf("one decrypt did not recover the payload — the record is double-encrypted "+
			"and its inner DEK is gone: %v", err)
	}
	if !strings.Contains(string(plain), "customers") {
		t.Fatalf("decrypted payload does not carry the event: %q", plain)
	}
	if envs[0].Topic != TopicDataDenied {
		t.Errorf("topic = %q, want %q", envs[0].Topic, TopicDataDenied)
	}
}

func TestBuildWriter_SignsWhatTheDurableBoundaryVerifies(t *testing.T) {
	sealB64, mekB64, _ := writerKeys()
	path := filepath.Join(t.TempDir(), "audit.log")

	if _, err := BuildWriter(SinkConfig{
		Backend: "file", FilePath: path, SealKey: sealB64, MEK: mekB64,
	}); err != nil {
		t.Fatalf("BuildWriter: %v", err)
	}

	sealRaw, _ := base64.StdEncoding.DecodeString(sealB64)
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	defer func() { _ = fs.Close() }()

	signed := NewSignedSink(fs, NewHMACEnvelopeSigner(sealRaw))
	err = signed.Append(context.Background(), Envelope{
		Topic: TopicDataDenied, Tenant: "acme", Payload: []byte("unsigned"),
	})
	if err == nil {
		t.Fatal("an unsigned envelope reached the durable appender")
	}
}

func TestBuildWriter_ProductionRefusesMemory(t *testing.T) {
	if _, err := BuildWriter(SinkConfig{Backend: "memory", Prod: true}); err == nil {
		t.Fatal("BuildWriter accepted the in-memory backend under production")
	}
	if _, err := BuildWriter(SinkConfig{Prod: true}); err == nil {
		t.Fatal("BuildWriter accepted the unset (memory) backend under production")
	}
}

func TestBuildWriter_RefusesConfiguredButInertCloud(t *testing.T) {
	sealB64, mekB64, _ := writerKeys()
	_, err := BuildWriter(SinkConfig{
		Backend:     "file",
		FilePath:    filepath.Join(t.TempDir(), "a.log"),
		SealKey:     sealB64,
		MEK:         mekB64,
		DynamoTable: "audit",
	})
	if err == nil {
		t.Fatal("cloud knobs set with AUDIT_SINK=file was accepted")
	}
}
