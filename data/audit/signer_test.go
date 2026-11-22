package audit

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"
)

func lookupEnv(k string) (string, bool) { return os.LookupEnv(k) }
func setEnv(t *testing.T, k, v string)  { t.Helper(); _ = os.Setenv(k, v) }
func unsetEnv(t *testing.T, k string)   { t.Helper(); _ = os.Unsetenv(k) }

func testKey32(b byte) []byte {
	out := make([]byte, 32)
	for i := range out {
		out[i] = b + byte(i)
	}
	return out
}

func TestHMACEnvelopeSigner_ShortKeyPanics(t *testing.T) {
	t.Parallel()

	for _, n := range []int{0, 1, 16, 31} {
		n := n
		t.Run("len-"+strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("%d-byte key did not panic", n)
				}
			}()
			_ = NewHMACEnvelopeSigner(make([]byte, n))
		})
	}
}

func TestHMACEnvelopeSigner_RoundTrip(t *testing.T) {
	t.Parallel()

	s := NewHMACEnvelopeSigner(testKey32(0x01))
	env := Envelope{
		Topic:      TopicDataIntent,
		Tenant:     "acme",
		Payload:    []byte("encrypted-bytes"),
		WrappedDEK: []byte("wrapped-dek"),
		Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
	}
	mac, err := s.Sign(env)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if len(mac) == 0 {
		t.Fatal("Sign returned empty MAC")
	}
	env.MAC = mac
	if err := s.Verify(env); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestHMACEnvelopeSigner_MissingMACRejected(t *testing.T) {
	t.Parallel()

	s := NewHMACEnvelopeSigner(testKey32(0x02))
	env := Envelope{Topic: TopicDataIntent, Tenant: "t", Payload: []byte("p")}
	err := s.Verify(env)
	if err == nil {
		t.Fatal("Verify accepted envelope with no MAC")
	}
	if !errors.Is(err, ErrEnvelopeMACInvalid) {
		t.Errorf("err = %v, want wrapped ErrEnvelopeMACInvalid", err)
	}
}

func TestHMACEnvelopeSigner_TamperedFieldsRejected(t *testing.T) {
	t.Parallel()

	s := NewHMACEnvelopeSigner(testKey32(0x03))
	base := Envelope{
		Topic:      TopicDataIntent,
		Tenant:     "acme",
		Payload:    []byte("original"),
		WrappedDEK: []byte("dek-original"),
		Timestamp:  time.Unix(1_700_000_000, 0).UTC(),
	}
	mac, err := s.Sign(base)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	mutations := map[string]func(*Envelope){
		"topic":      func(e *Envelope) { e.Topic = TopicDataDenied },
		"tenant":     func(e *Envelope) { e.Tenant = "evil" },
		"payload":    func(e *Envelope) { e.Payload = []byte("tampered") },
		"wrappeddek": func(e *Envelope) { e.WrappedDEK = []byte("dek-evil") },
		"timestamp":  func(e *Envelope) { e.Timestamp = e.Timestamp.Add(time.Hour) },
		"mac":        func(e *Envelope) { e.MAC[0] ^= 0xFF },
	}
	for name, mutate := range mutations {
		name, mutate := name, mutate
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := base
			env.MAC = append([]byte(nil), mac...)
			mutate(&env)
			err := s.Verify(env)
			if err == nil {
				t.Fatalf("Verify accepted tampered %s field", name)
			}
			if !errors.Is(err, ErrEnvelopeMACInvalid) {
				t.Errorf("err = %v, want wrapped ErrEnvelopeMACInvalid", err)
			}
		})
	}
}

func TestHMACEnvelopeSigner_WrongKeyRejected(t *testing.T) {
	t.Parallel()

	signer := NewHMACEnvelopeSigner(testKey32(0x04))
	verifier := NewHMACEnvelopeSigner(testKey32(0x05))
	env := Envelope{Topic: TopicDataIntent, Tenant: "t", Payload: []byte("p"),
		Timestamp: time.Unix(1_700_000_000, 0).UTC()}
	mac, err := signer.Sign(env)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	env.MAC = mac
	err = verifier.Verify(env)
	if err == nil {
		t.Fatal("Verify accepted envelope signed under different key")
	}
	if !errors.Is(err, ErrEnvelopeMACInvalid) {
		t.Errorf("err = %v, want wrapped ErrEnvelopeMACInvalid", err)
	}
}

func TestSignedSink_RejectsUnsigned(t *testing.T) {
	t.Parallel()

	inner := NewInMemSink()
	verifier := NewHMACEnvelopeSigner(testKey32(0x06))
	sink := NewSignedSink(inner, verifier)
	env := Envelope{Topic: TopicDataIntent, Tenant: "t", Payload: []byte("p")}
	if err := sink.Append(context.Background(), env); err == nil {
		t.Fatal("SignedSink accepted unsigned envelope")
	}
	if len(inner.All()) != 0 {
		t.Errorf("inner sink received %d envelopes, want 0", len(inner.All()))
	}
}

func TestSignedSink_AcceptsValidSignature(t *testing.T) {
	t.Parallel()

	inner := NewInMemSink()
	signer := NewHMACEnvelopeSigner(testKey32(0x07))
	sink := NewSignedSink(inner, signer)

	env := Envelope{Topic: TopicDataIntent, Tenant: "t", Payload: []byte("p"),
		Timestamp: time.Unix(1_700_000_000, 0).UTC()}
	mac, err := signer.Sign(env)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	env.MAC = mac
	if err := sink.Append(context.Background(), env); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if got := len(inner.All()); got != 1 {
		t.Errorf("inner sink count = %d, want 1", got)
	}
}

func TestSignedSink_NilArgsPanic(t *testing.T) {
	t.Parallel()

	t.Run("nil-inner", func(t *testing.T) {
		t.Parallel()
		defer func() {
			if r := recover(); r == nil {
				t.Error("NewSignedSink with nil inner did not panic")
			}
		}()
		_ = NewSignedSink(nil, NewHMACEnvelopeSigner(testKey32(0x08)))
	})
	t.Run("nil-verifier", func(t *testing.T) {
		t.Parallel()
		defer func() {
			if r := recover(); r == nil {
				t.Error("NewSignedSink with nil verifier did not panic")
			}
		}()
		_ = NewSignedSink(NewInMemSink(), nil)
	})
}

func TestNewChainWriter_NoopEncryptor_PanicsInProduction(t *testing.T) {
	prev, prevSet := lookupEnv("SUPERCLUSTER_ENV")
	defer func() {
		if prevSet {
			setEnv(t, "SUPERCLUSTER_ENV", prev)
		} else {
			unsetEnv(t, "SUPERCLUSTER_ENV")
		}
	}()

	setEnv(t, "SUPERCLUSTER_ENV", "production")
	defer func() {
		if r := recover(); r == nil {
			t.Error("NewChainWriter with noop encryptor under production env did not panic")
		}
	}()
	_ = NewChainWriter(NewInMemSink(), NewContentScanner(), newNoopEncryptor())
}

func TestNewChainWriter_NoopEncryptor_AllowedOutsideProduction(t *testing.T) {
	prev, prevSet := lookupEnv("SUPERCLUSTER_ENV")
	defer func() {
		if prevSet {
			setEnv(t, "SUPERCLUSTER_ENV", prev)
		} else {
			unsetEnv(t, "SUPERCLUSTER_ENV")
		}
	}()

	for _, env := range []string{"", "dev", "test", "staging", "canary"} {
		env := env
		if env == "" {
			unsetEnv(t, "SUPERCLUSTER_ENV")
		} else {
			setEnv(t, "SUPERCLUSTER_ENV", env)
		}
		if w := NewChainWriter(NewInMemSink(), NewContentScanner(), newNoopEncryptor()); w == nil {
			t.Errorf("env=%q: NewChainWriter returned nil", env)
		}
	}
}

func v4Envelope() Envelope {
	return Envelope{
		Topic: TopicDataResult, Tenant: "acme",
		Payload: []byte("sha=abc"), Timestamp: time.Unix(1_700_000_000, 0),
		AgentID: "agent-7", ParentWorkflow: "swarm-tickets",
	}
}

func TestSchemaV4_SignVerifyRoundTrip(t *testing.T) {
	s := NewHMACEnvelopeSigner(bytes.Repeat([]byte{0x42}, 32))
	env := v4Envelope()
	mac, err := s.Sign(env)
	if err != nil {
		t.Fatal(err)
	}
	env.MAC = mac
	if err := s.Verify(env); err != nil {
		t.Fatalf("v4 round-trip: %v", err)
	}
}

func TestSchemaV4_StrippedAttributionRejected(t *testing.T) {
	s := NewHMACEnvelopeSigner(bytes.Repeat([]byte{0x42}, 32))
	env := v4Envelope()
	mac, _ := s.Sign(env)
	for name, mutate := range map[string]func(*Envelope){
		"strip_agent":    func(e *Envelope) { e.AgentID = "" },
		"strip_workflow": func(e *Envelope) { e.ParentWorkflow = "" },
		"swap_agent":     func(e *Envelope) { e.AgentID = "agent-8" },
		"strip_both":     func(e *Envelope) { e.AgentID, e.ParentWorkflow = "", "" },
	} {
		forged := env
		forged.MAC = mac
		mutate(&forged)
		if err := s.Verify(forged); err == nil {
			t.Fatalf("%s: forged envelope must not verify", name)
		}
	}
}

func TestSchemaV4_LegacyMACStillVerifies(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	env := Envelope{Topic: TopicDataIntent, Tenant: "acme",
		Payload: []byte("x"), Timestamp: time.Unix(1_700_000_000, 0)}
	mac := hmac.New(sha256.New, key)
	writeLenString(mac, env.Topic)
	writeLenString(mac, env.Tenant)
	writeLenBytes(mac, env.Payload)
	writeLenBytes(mac, env.WrappedDEK)
	var ts [8]byte
	binary.LittleEndian.PutUint64(ts[:], uint64(env.Timestamp.UnixNano()))
	mac.Write(ts[:])
	env.MAC = mac.Sum(nil)
	if err := NewHMACEnvelopeSigner(key).Verify(env); err != nil {
		t.Fatalf("legacy MAC must verify unchanged: %v", err)
	}
}
