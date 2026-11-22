package audit

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func lineageEnvelope() Envelope {
	env := v4Envelope()
	env.AgentID, env.ParentAgentID, env.RootAgentID = "sub-1", "agent-7", "agent-7"
	return env
}

func TestLineageV1_BoundAndBackwardCompatible(t *testing.T) {
	s := NewHMACEnvelopeSigner(bytes.Repeat([]byte{0x42}, 32))
	env := lineageEnvelope()
	mac, _ := s.Sign(env)
	env.MAC = mac
	if err := s.Verify(env); err != nil {
		t.Fatalf("lineage round-trip: %v", err)
	}
	for name, mutate := range map[string]func(*Envelope){
		"strip_parent": func(e *Envelope) { e.ParentAgentID = "" },
		"swap_root":    func(e *Envelope) { e.RootAgentID = "agent-8" },
		"strip_both":   func(e *Envelope) { e.ParentAgentID, e.RootAgentID = "", "" },
	} {
		forged := env
		mutate(&forged)
		if s.Verify(forged) == nil {
			t.Fatalf("%s: forged lineage must not verify", name)
		}
	}
}

func TestLineageV1_PreLineageV4MACStillVerifies(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	env := v4Envelope()
	mac := hmac.New(sha256.New, key)
	writeLenString(mac, env.Topic)
	writeLenString(mac, env.Tenant)
	writeLenBytes(mac, env.Payload)
	writeLenBytes(mac, env.WrappedDEK)
	var ts [8]byte
	binary.LittleEndian.PutUint64(ts[:], uint64(env.Timestamp.UnixNano()))
	mac.Write(ts[:])
	mac.Write([]byte("schemav4"))
	writeLenString(mac, env.AgentID)
	writeLenString(mac, env.ParentWorkflow)
	env.MAC = mac.Sum(nil)
	if err := NewHMACEnvelopeSigner(key).Verify(env); err != nil {
		t.Fatalf("a pre-lineage attributed MAC must verify unchanged: %v", err)
	}
}

func TestFileSink_TrailingBytesRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	env := lineageEnvelope()
	if err := fs.Append(context.Background(), env); err != nil {
		t.Fatal(err)
	}
	fs.Close()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body := raw[8:]
	if _, err := decodeRecord(body); err != nil {
		t.Fatalf("the record itself must decode: %v", err)
	}
	if _, err := decodeRecord(append(append([]byte(nil), body...), 0)); err == nil {
		t.Fatal("a trailing byte must be refused")
	}
}

func TestFileSink_LineageRoundTripsAndChainVerifies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := linkSigner()
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	ls := NewLinkedSink(fs, s, "gw#host#boot1")
	for i := 0; i < 4; i++ {
		env := signed(t, s, "acme", i)
		if i%2 == 1 {
			env.AgentID, env.ParentWorkflow, env.ParentAgentID, env.RootAgentID = "sub-1", "root", "root", "root"
			env.MAC, _ = s.Sign(env)
		}
		if err := ls.Append(context.Background(), env); err != nil {
			t.Fatal(err)
		}
	}
	fs.Close()
	r, err := VerifyFile(path, s)
	if err != nil || !r.OK() || r.Records != 4 {
		t.Fatalf("report = %+v err %v", r, err)
	}
	envs, err := ReadAll(path)
	if err != nil {
		t.Fatal(err)
	}
	if envs[1].ParentAgentID != "root" || envs[1].RootAgentID != "root" || envs[0].ParentAgentID != "" {
		t.Fatalf("lineage did not round-trip: %+v / %+v", envs[0], envs[1])
	}

	path2 := filepath.Join(t.TempDir(), "b.log")
	fs2, _ := NewFileSink(path2)
	env := lineageEnvelope()
	env.MAC, _ = s.Sign(env)
	_ = fs2.Append(context.Background(), env)
	fs2.Close()
	got, err := ReadAll(path2)
	if err != nil || len(got) != 1 || got[0].RootAgentID != "agent-7" || got[0].Writer != "" || s.Verify(got[0]) != nil {
		t.Fatalf("unlinked lineage record: %+v err %v", got, err)
	}
}
