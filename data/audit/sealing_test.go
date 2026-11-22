package audit

import (
	"bytes"
	"context"
	"testing"
	"time"
)

type captureSink struct{ last Envelope }

func (c *captureSink) Append(_ context.Context, e Envelope) error { c.last = e; return nil }

func TestSealingSink_EncryptsThenSigns_InnerVerifies(t *testing.T) {
	signer := NewHMACEnvelopeSigner(testKey32(1))
	enc, err := NewCipherEncryptor(NewStaticMasterKey(testKey32(2)))
	if err != nil {
		t.Fatalf("NewCipherEncryptor: %v", err)
	}
	cap := &captureSink{}
	sealed := NewSealingSink(NewSignedSink(cap, signer), enc, signer)

	plain := []byte("no_write_grant orders")
	err = sealed.Append(context.Background(), Envelope{Topic: TopicDataDenied, Tenant: "acme", Payload: plain, Timestamp: time.Unix(0, 1).UTC(), AgentID: "a1"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if bytes.Equal(cap.last.Payload, plain) {
		t.Fatal("payload reached inner sink in PLAINTEXT")
	}
	if len(cap.last.WrappedDEK) == 0 {
		t.Fatal("no wrapped DEK on sealed envelope")
	}
	if err := signer.Verify(cap.last); err != nil {
		t.Fatalf("persisted MAC does not verify: %v", err)
	}
}

func TestSealingSink_TamperedPayload_FailsVerify(t *testing.T) {
	signer := NewHMACEnvelopeSigner(testKey32(1))
	enc, _ := NewCipherEncryptor(NewStaticMasterKey(testKey32(2)))
	cap := &captureSink{}
	sealed := NewSealingSink(cap, enc, signer)
	_ = sealed.Append(context.Background(), Envelope{Topic: TopicDataDenied, Tenant: "acme", Payload: []byte("x"), Timestamp: time.Unix(0, 1).UTC()})
	tampered := cap.last
	tampered.Payload = append([]byte(nil), tampered.Payload...)
	tampered.Payload[0] ^= 0xFF
	if err := signer.Verify(tampered); err == nil {
		t.Fatal("tampered ciphertext verified — MAC does not cover payload")
	}
}

func TestSealingSink_EmptyTenant_FailsClosed(t *testing.T) {
	signer := NewHMACEnvelopeSigner(testKey32(1))
	enc, _ := NewCipherEncryptor(NewStaticMasterKey(testKey32(2)))
	sealed := NewSealingSink(&captureSink{}, enc, signer)
	if err := sealed.Append(context.Background(), Envelope{Topic: TopicDataDenied, Tenant: "", Payload: []byte("x"), Timestamp: time.Unix(0, 1).UTC()}); err == nil {
		t.Fatal("empty-tenant seal must fail closed (tenant is AAD)")
	}
}
