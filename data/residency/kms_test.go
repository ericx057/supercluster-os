package residency

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	audit "github.com/ericx057/supercluster-dataplane/data/audit"
)

func kmsFixture(t *testing.T, tenant string, region Region, keyID string) (*KMSMasterKey, *KeyRing, *StaticKMSProvider) {
	t.Helper()
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatalf("seed: %v", err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatalf("keyring: %v", err)
	}
	if err := kr.BindKey(context.Background(), tenant, region, keyID); err != nil {
		t.Fatalf("bind: %v", err)
	}
	provider := NewStaticKMSProvider()
	if err := provider.RegisterKey(keyID); err != nil {
		t.Fatalf("provider register: %v", err)
	}
	mk, err := NewKMSMasterKey(kr, provider, tenant, region)
	if err != nil {
		t.Fatalf("master: %v", err)
	}
	return mk, kr, provider
}

func TestNewKMSMasterKey_NilKeyRing(t *testing.T) {
	_, err := NewKMSMasterKey(nil, NewStaticKMSProvider(), "tenant-a", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKMSMasterKey_NilProvider(t *testing.T) {
	_, err := NewKMSMasterKey(mustKeyRing(t, NewInMemoryStore(), NewFakeSink()), nil, "tenant-a", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKMSMasterKey_EmptyTenant(t *testing.T) {
	_, err := NewKMSMasterKey(mustKeyRing(t, NewInMemoryStore(), NewFakeSink()), NewStaticKMSProvider(), "", "us-east-1")
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKMSMasterKey_InvalidRegion(t *testing.T) {
	_, err := NewKMSMasterKey(mustKeyRing(t, NewInMemoryStore(), NewFakeSink()), NewStaticKMSProvider(), "tenant-a", Region(""))
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKMSMasterKey_NilTimeout(t *testing.T) {
	_, err := NewKMSMasterKey(
		mustKeyRing(t, NewInMemoryStore(), NewFakeSink()),
		NewStaticKMSProvider(),
		"tenant-a", "us-east-1",
		WithKMSTimeout(0),
	)
	requireCoreCode(t, err, core.INVALID_QUERY)
}

func TestNewKMSMasterKey_HappyPath(t *testing.T) {
	mk, _, _ := kmsFixture(t, "tenant-a", "us-east-1", "cmk-abc")
	if mk == nil {
		t.Fatal("nil master key")
	}
}

func TestKMSMasterKey_SatisfiesAuditInterface(t *testing.T) {
	var _ audit.MasterKey = (*KMSMasterKey)(nil)
}

func TestKMSMasterKey_WrapUnwrap_Roundtrip(t *testing.T) {
	mk, _, _ := kmsFixture(t, "tenant-a", "us-east-1", "cmk-abc")
	dek := make([]byte, 32)
	for i := range dek {
		dek[i] = byte(i)
	}
	wrapped, err := mk.Wrap(dek)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	if len(wrapped) == 0 {
		t.Fatal("wrapped is empty")
	}
	if string(wrapped) == string(dek) {
		t.Fatal("wrapped equals plaintext")
	}
	unwrapped, err := mk.Unwrap(wrapped)
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if string(unwrapped) != string(dek) {
		t.Fatalf("unwrap mismatch: got %x want %x", unwrapped, dek)
	}
}

func TestKMSMasterKey_Wrap_DefensiveCopyOfDEK(t *testing.T) {
	mk, _, _ := kmsFixture(t, "tenant-a", "us-east-1", "cmk-abc")
	dek := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32}
	wrapped, err := mk.Wrap(dek)
	if err != nil {
		t.Fatal(err)
	}
	for i := range dek {
		dek[i] = 0xff
	}
	unwrapped, err := mk.Unwrap(wrapped)
	if err != nil {
		t.Fatalf("unwrap after tamper: %v", err)
	}
	for i, b := range unwrapped {
		if b == 0xff {
			t.Fatalf("byte %d was tampered: %x", i, unwrapped)
		}
	}
}

func TestKMSMasterKey_TenantIsolation(t *testing.T) {
	store := NewInMemoryStore()
	pa := optInPolicy()
	pa.Tenant = "tenant-a"
	pb := optInPolicy()
	pb.Tenant = "tenant-b"
	if err := store.Put(context.Background(), pa); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), pb); err != nil {
		t.Fatal(err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-a"); err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(context.Background(), "tenant-b", "us-east-1", "cmk-b"); err != nil {
		t.Fatal(err)
	}
	provider := NewStaticKMSProvider()
	if err := provider.RegisterKey("cmk-a"); err != nil {
		t.Fatal(err)
	}
	if err := provider.RegisterKey("cmk-b"); err != nil {
		t.Fatal(err)
	}
	mkA, err := NewKMSMasterKey(kr, provider, "tenant-a", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	mkB, err := NewKMSMasterKey(kr, provider, "tenant-b", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}

	dek := []byte("0123456789abcdef0123456789abcdef")
	wrappedByA, err := mkA.Wrap(dek)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mkB.Unwrap(wrappedByA); err == nil {
		t.Fatal("tenant-b should not be able to unwrap tenant-a wrapped DEK")
	}
}

func TestKMSMasterKey_RegionMiss(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatal(err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	provider := NewStaticKMSProvider()
	if err := provider.RegisterKey("cmk-abc"); err != nil {
		t.Fatal(err)
	}
	mk, err := NewKMSMasterKey(kr, provider, "tenant-a", "ap-south-1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = mk.Wrap([]byte("anything"))
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
	_, err = mk.Unwrap([]byte("anything"))
	requireCoreCode(t, err, core.RESIDENCY_VIOLATION)
}

func TestKMSMasterKey_MissingBinding(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatal(err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	provider := NewStaticKMSProvider()
	mk, err := NewKMSMasterKey(kr, provider, "tenant-a", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = mk.Wrap([]byte("anything"))
	requireCoreCode(t, err, core.SOURCE_NOT_FOUND)
}

func TestKMSMasterKey_ProviderUnknownKey(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatal(err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	provider := NewStaticKMSProvider()
	mk, err := NewKMSMasterKey(kr, provider, "tenant-a", "us-east-1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = mk.Wrap([]byte("dek"))
	if err == nil {
		t.Fatal("expected provider error")
	}
}

func TestKMSMasterKey_UnwrapTamper(t *testing.T) {
	mk, _, _ := kmsFixture(t, "tenant-a", "us-east-1", "cmk-abc")
	wrapped, err := mk.Wrap([]byte("good-dek-32-bytes-padded-______!"))
	if err != nil {
		t.Fatal(err)
	}
	wrapped[len(wrapped)/2] ^= 0x01
	if _, err := mk.Unwrap(wrapped); err == nil {
		t.Fatal("tampered ciphertext should not authenticate")
	}
}

func TestKMSMasterKey_TimeoutHonoured(t *testing.T) {
	store := NewInMemoryStore()
	if err := store.Put(context.Background(), optInPolicy()); err != nil {
		t.Fatal(err)
	}
	kr, err := NewKeyRing(store, NewFakeSink())
	if err != nil {
		t.Fatal(err)
	}
	if err := kr.BindKey(context.Background(), "tenant-a", "us-east-1", "cmk-abc"); err != nil {
		t.Fatal(err)
	}
	provider := &slowProvider{delay: 100 * time.Millisecond}
	mk, err := NewKMSMasterKey(kr, provider, "tenant-a", "us-east-1",
		WithKMSTimeout(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	_, err = mk.Wrap([]byte("dek"))
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

type slowProvider struct{ delay time.Duration }

func (p *slowProvider) Wrap(ctx context.Context, _ string, _ []byte) ([]byte, error) {
	select {
	case <-time.After(p.delay):
		return []byte("never-real"), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (p *slowProvider) Unwrap(ctx context.Context, _ string, _ []byte) ([]byte, error) {
	select {
	case <-time.After(p.delay):
		return []byte("never-real"), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestStaticKMSProvider_RegisterKey_RejectsEmpty(t *testing.T) {
	p := NewStaticKMSProvider()
	if err := p.RegisterKey(""); err == nil {
		t.Fatal("expected reject empty keyID")
	}
}

func TestStaticKMSProvider_RegisterKey_Idempotent(t *testing.T) {
	p := NewStaticKMSProvider()
	if err := p.RegisterKey("cmk-x"); err != nil {
		t.Fatal(err)
	}
	if err := p.RegisterKey("cmk-x"); err != nil {
		t.Fatalf("idempotent: %v", err)
	}
}

func TestStaticKMSProvider_Wrap_UnknownKey(t *testing.T) {
	p := NewStaticKMSProvider()
	_, err := p.Wrap(context.Background(), "cmk-missing", []byte("dek"))
	if err == nil {
		t.Fatal("expected unknown key error")
	}
}

func TestStaticKMSProvider_Unwrap_UnknownKey(t *testing.T) {
	p := NewStaticKMSProvider()
	_, err := p.Unwrap(context.Background(), "cmk-missing", []byte("wrap"))
	if err == nil {
		t.Fatal("expected unknown key error")
	}
}

func TestStaticKMSProvider_Wrap_Roundtrip(t *testing.T) {
	p := NewStaticKMSProvider()
	if err := p.RegisterKey("cmk-x"); err != nil {
		t.Fatal(err)
	}
	wrapped, err := p.Wrap(context.Background(), "cmk-x", []byte("dek-32-bytes-padded-______!____!"))
	if err != nil {
		t.Fatal(err)
	}
	unwrapped, err := p.Unwrap(context.Background(), "cmk-x", wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if string(unwrapped) != "dek-32-bytes-padded-______!____!" {
		t.Fatalf("roundtrip: %s", unwrapped)
	}
}

func TestStaticKMSProvider_Unwrap_WrongKey(t *testing.T) {
	p := NewStaticKMSProvider()
	if err := p.RegisterKey("cmk-a"); err != nil {
		t.Fatal(err)
	}
	if err := p.RegisterKey("cmk-b"); err != nil {
		t.Fatal(err)
	}
	wrapped, err := p.Wrap(context.Background(), "cmk-a", []byte("dek-32-bytes-padded-______!____!"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Unwrap(context.Background(), "cmk-b", wrapped); err == nil {
		t.Fatal("cross-key unwrap should fail")
	}
}

func TestStaticKMSProvider_Wrap_CtxCancelled(t *testing.T) {
	p := NewStaticKMSProvider()
	if err := p.RegisterKey("cmk-x"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := p.Wrap(ctx, "cmk-x", []byte("dek"))
	if err == nil {
		t.Fatal("expected ctx cancelled")
	}
}

func TestStaticKMSProvider_Unwrap_CtxCancelled(t *testing.T) {
	p := NewStaticKMSProvider()
	if err := p.RegisterKey("cmk-x"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := p.Unwrap(ctx, "cmk-x", []byte("wrap"))
	if err == nil {
		t.Fatal("expected ctx cancelled")
	}
}
