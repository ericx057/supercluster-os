package audit

import (
	"context"
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func b64key(b byte) string { return base64.StdEncoding.EncodeToString(testKey32(b)) }

func TestLoadMasterKeyConfig_AcceptsValidAndRejectsInvalidEnv(t *testing.T) {
	valid := `{"old":"` + b64key(1) + `","new":"` + b64key(2) + `"}`
	for _, tc := range []struct {
		raw, active, legacy, mek, backend string
		bad                               bool
	}{
		{backend: "memory"},
		{mek: b64key(1), backend: "file"},
		{raw: valid, active: "new", legacy: "old", backend: "file"},
		{raw: valid, active: "new", backend: "cloud"},
		{raw: valid, active: "new", backend: "memory", bad: true},
		{raw: valid, active: "new", backend: "", bad: true},
		{raw: valid, backend: "file", bad: true},
		{active: "new", backend: "file", bad: true},
		{legacy: "old", backend: "file", bad: true},
		{raw: valid, active: "missing", backend: "file", bad: true},
		{raw: valid, active: "new", legacy: "missing", backend: "file", bad: true},
		{raw: valid, active: "new", mek: b64key(1), backend: "file", bad: true},
		{raw: `{"new":"secret-canary"}`, active: "new", backend: "file", bad: true},
		{raw: `{"new":"` + b64key(1) + `","new":"` + b64key(2) + `"}`, active: "new", backend: "file", bad: true},
		{raw: valid + `{}`, active: "new", backend: "file", bad: true},
		{raw: `null`, active: "new", backend: "file", bad: true},
		{raw: `[]`, active: "new", backend: "file", bad: true},
		{raw: `{"new":null}`, active: "new", backend: "file", bad: true},
	} {
		env := map[string]string{"AUDIT_MASTER_KEYS": tc.raw, "AUDIT_ACTIVE_KEY_ID": tc.active, "AUDIT_LEGACY_KEY_ID": tc.legacy, "AUDIT_MEK": tc.mek, "AUDIT_SINK": tc.backend}
		cfg, err := LoadMasterKeyConfig(func(k string) string { return env[k] })
		if (err != nil) != tc.bad {
			t.Fatalf("configuration error mismatch: %v", err)
		}
		if err != nil {
			if strings.Contains(err.Error(), "secret-canary") || strings.Contains(err.Error(), b64key(1)) {
				t.Fatal("key leaked in error")
			}
			continue
		}
		if tc.active != "" && (cfg.ActiveKeyID != tc.active || cfg.LegacyKeyID != tc.legacy || cfg.Keys["new"] != b64key(2)) {
			t.Fatal("keyring config lost")
		}
	}
}

func TestBuildMasterKey_RejectsInvalidOrConflictingConfig(t *testing.T) {
	for _, cfg := range []MasterKeyConfig{
		{},
		{MEK: b64key(1), ActiveKeyID: "a", Keys: map[string]string{"a": b64key(1)}},
		{ActiveKeyID: "a", Keys: map[string]string{"a": "invalid"}},
		{ActiveKeyID: "a", Keys: map[string]string{"a": b64key(1)}, LegacyKeyID: "missing"},
		{Keys: map[string]string{"a": b64key(1)}},
	} {
		if _, err := BuildMasterKey(cfg); err == nil {
			t.Fatal("accepted invalid configuration")
		}
	}
	cfg := SinkConfig{Backend: "file", FilePath: filepath.Join(t.TempDir(), "audit.log"), SealKey: b64key(1), MEK: b64key(2), MasterKeys: MasterKeyConfig{ActiveKeyID: "a", Keys: map[string]string{"a": b64key(2)}}}
	if _, err := BuildSink(cfg); err == nil {
		t.Fatal("accepted conflicting sink keys")
	}
	if _, err := BuildWriter(cfg); err == nil {
		t.Fatal("accepted conflicting writer keys")
	}
}

func TestBuildSink_UnconfiguredNonProd_InMemSink(t *testing.T) {
	s, err := BuildSink(SinkConfig{})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if _, ok := s.(*InMemSink); !ok {
		t.Fatalf("want *InMemSink, got %T", s)
	}
}

func TestBuildSink_UnconfiguredProd_RefusesBoot(t *testing.T) {
	if _, err := BuildSink(SinkConfig{Prod: true}); err == nil {
		t.Fatal("production + unconfigured sink must refuse to boot")
	}
}

func TestBuildSink_Cloud_FailsClosed(t *testing.T) {
	if sink, err := BuildSink(SinkConfig{Backend: "cloud"}); err == nil || sink != nil {
		t.Fatalf("unconfigured cloud sink must refuse boot, got sink=%v err=%v", sink, err)
	}
}

func TestBuildSink_DynamoVarsWithoutCloud_RefuseBoot(t *testing.T) {
	for _, c := range []SinkConfig{
		{DynamoTable: "audit"},
		{Backend: "memory", DynamoRegion: "us-east-1"},
		{Backend: "file", FilePath: "/x", SealKey: b64key(1), MEK: b64key(2), DynamoEndpoint: "http://localhost:1"},
	} {
		sink, err := BuildSink(c)
		if err == nil || sink != nil {
			t.Fatalf("AUDIT_DYNAMO_* with AUDIT_SINK=%q must refuse boot, got sink=%v err=%v", c.Backend, sink, err)
		}
	}
}

func TestBuildSink_File_SealedDurableChain(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sealed.log")
	s, err := BuildSink(SinkConfig{Backend: "file", FilePath: path, SealKey: b64key(1), MEK: b64key(2)})
	if err != nil {
		t.Fatalf("BuildSink(file): %v", err)
	}
	if err := s.Append(context.Background(), Envelope{Topic: TopicDataDenied, Tenant: "acme", Payload: []byte("secret detail"), Timestamp: time.Unix(0, 1).UTC()}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	recs, err := ReadAll(path)
	if err != nil || len(recs) != 1 {
		t.Fatalf("want 1 durable record, got %d (err %v)", len(recs), err)
	}
	if string(recs[0].Payload) == "secret detail" {
		t.Fatal("payload persisted in plaintext — not sealed")
	}
	if len(recs[0].MAC) == 0 || len(recs[0].WrappedDEK) == 0 {
		t.Fatal("durable record missing MAC or wrapped DEK")
	}
}

func TestBuildSink_File_BadKeyLength_ClearError(t *testing.T) {
	short := base64.StdEncoding.EncodeToString([]byte("too-short"))
	_, err := BuildSink(SinkConfig{Backend: "file", FilePath: "/x", SealKey: short, MEK: b64key(2)})
	if err == nil {
		t.Fatal("non-32-byte AUDIT_SEAL_KEY must be a clean boot error, not a panic")
	}
}
