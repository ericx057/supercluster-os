package result

import (
	"errors"
	"reflect"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var hexCharFull = regexp.MustCompile(`^[0-9a-f]{64}$`)

func testKey(seed string) []byte {
	out := make([]byte, minKeyBytes)
	n := copy(out, seed)
	for i := n; i < minKeyBytes; i++ {
		out[i] = 'x'
	}
	return out
}

func TestKeyring_Hash_DeterministicForSameInput(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("secret-key-1")); err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	v := []byte("alice@example.com")
	a, err := kr.Hash("acme", v)
	if err != nil {
		t.Fatalf("Hash#1: %v", err)
	}
	b, err := kr.Hash("acme", v)
	if err != nil {
		t.Fatalf("Hash#2: %v", err)
	}
	if a != b {
		t.Errorf("Hash not deterministic: %q != %q", a, b)
	}
}

func TestKeyring_Hash_DifferentTenantsDifferOnSameKey(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	shared := testKey("shared-secret")
	if _, err := kr.Rotate("t1", shared); err != nil {
		t.Fatalf("Rotate t1: %v", err)
	}
	if _, err := kr.Rotate("t2", shared); err != nil {
		t.Fatalf("Rotate t2: %v", err)
	}

	v := []byte("same-input")
	h1, err := kr.Hash("t1", v)
	if err != nil {
		t.Fatalf("Hash t1: %v", err)
	}
	h2, err := kr.Hash("t2", v)
	if err != nil {
		t.Fatalf("Hash t2: %v", err)
	}
	if h1 == h2 {
		t.Errorf("tenants share hashes: %q (expected domain separation)", h1)
	}
}

func TestKeyring_Hash_IsFullHMACWidth(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("k")); err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	for _, input := range [][]byte{
		[]byte(""),
		[]byte("a"),
		[]byte("longer-input-string"),
		make([]byte, 4096),
	} {
		h, err := kr.Hash("acme", input)
		if err != nil {
			t.Fatalf("Hash: %v", err)
		}
		if !hexCharFull.MatchString(h) {
			t.Errorf("Hash(%d bytes) = %q, want 64 lowercase hex chars (256-bit HMAC)", len(input), h)
		}
	}
}

func TestKeyring_Rotate_NewVersionDiffersFromOld(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("key-v1")); err != nil {
		t.Fatalf("Rotate v1: %v", err)
	}
	pre, err := kr.Hash("acme", []byte("payload"))
	if err != nil {
		t.Fatalf("Hash pre: %v", err)
	}
	if _, err := kr.Rotate("acme", testKey("key-v2")); err != nil {
		t.Fatalf("Rotate v2: %v", err)
	}
	post, err := kr.Hash("acme", []byte("payload"))
	if err != nil {
		t.Fatalf("Hash post: %v", err)
	}
	if pre == post {
		t.Errorf("rotation did not change hash: pre=%q post=%q", pre, post)
	}
}

func TestKeyring_Rotate_EmitsExactlyOneEvent(t *testing.T) {
	t.Parallel()

	var (
		mu     sync.Mutex
		events []RotationEvent
	)
	emit := func(e RotationEvent) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	}

	kr := NewMemoryKeyring(emit)
	v1, err := kr.Rotate("acme", testKey("k1"))
	if err != nil {
		t.Fatalf("Rotate v1: %v", err)
	}
	v2, err := kr.Rotate("acme", testKey("k2"))
	if err != nil {
		t.Fatalf("Rotate v2: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("emitted %d events, want 2", len(events))
	}

	first := events[0]
	if first.Tenant != "acme" {
		t.Errorf("event[0].Tenant = %q, want %q", first.Tenant, "acme")
	}
	if first.OldVersion != 0 {
		t.Errorf("event[0].OldVersion = %d, want 0", first.OldVersion)
	}
	if first.NewVersion != v1 {
		t.Errorf("event[0].NewVersion = %d, want %d", first.NewVersion, v1)
	}
	if first.At.IsZero() {
		t.Errorf("event[0].At is zero")
	}

	second := events[1]
	if second.OldVersion != v1 {
		t.Errorf("event[1].OldVersion = %d, want %d", second.OldVersion, v1)
	}
	if second.NewVersion != v2 {
		t.Errorf("event[1].NewVersion = %d, want %d", second.NewVersion, v2)
	}
}

func TestKeyring_HashAt_OldVersionStillReadable(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	v1, err := kr.Rotate("acme", testKey("k1"))
	if err != nil {
		t.Fatalf("Rotate v1: %v", err)
	}
	pre, err := kr.Hash("acme", []byte("x"))
	if err != nil {
		t.Fatalf("Hash pre: %v", err)
	}
	if _, err := kr.Rotate("acme", testKey("k2")); err != nil {
		t.Fatalf("Rotate v2: %v", err)
	}
	got, err := kr.HashAt("acme", v1, []byte("x"))
	if err != nil {
		t.Fatalf("HashAt(v1): %v", err)
	}
	if got != pre {
		t.Errorf("HashAt(v1) = %q, want %q", got, pre)
	}
}

func TestKeyring_Hash_UnknownTenant_ReturnsTypedError(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	_, err := kr.Hash("ghost", []byte("v"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "redaction_key_missing" {
		t.Errorf("Message = %q, want %q", ce.Message, "redaction_key_missing")
	}
}

func TestKeyring_HashAt_UnknownVersion_ReturnsTypedError(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("k")); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	_, err := kr.HashAt("acme", 99, []byte("v"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "redaction_key_missing" {
		t.Errorf("Message = %q, want %q", ce.Message, "redaction_key_missing")
	}
}

func TestKeyring_Concurrent_RotationAndHash_NoTornKeys(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	if _, err := kr.Rotate("acme", testKey("k1")); err != nil {
		t.Fatalf("Rotate v1: %v", err)
	}
	v1Hash, err := kr.Hash("acme", []byte("payload"))
	if err != nil {
		t.Fatalf("Hash v1: %v", err)
	}

	const readers = 32
	var (
		start sync.WaitGroup
		done  sync.WaitGroup
		bad   atomic.Int64
	)
	start.Add(1)
	done.Add(readers + 1)

	for i := 0; i < readers; i++ {
		go func() {
			defer done.Done()
			start.Wait()
			for j := 0; j < 200; j++ {
				h, err := kr.Hash("acme", []byte("payload"))
				if err != nil {
					bad.Add(1)
					return
				}
				if !hexCharFull.MatchString(h) {
					bad.Add(1)
					return
				}
			}
		}()
	}

	go func() {
		defer done.Done()
		start.Wait()
		if _, err := kr.Rotate("acme", testKey("k2")); err != nil {
			bad.Add(1)
		}
	}()

	start.Done()
	done.Wait()

	if bad.Load() != 0 {
		t.Fatalf("torn or errored hashes observed: %d", bad.Load())
	}

	v2Hash, err := kr.Hash("acme", []byte("payload"))
	if err != nil {
		t.Fatalf("Hash post: %v", err)
	}
	if v2Hash == v1Hash {
		t.Errorf("post-rotation hash equals pre-rotation hash %q", v2Hash)
	}
}

func TestKeyring_Zero_RejectsCalls(t *testing.T) {
	t.Parallel()

	var kr MemoryKeyring
	_, err := kr.Hash("acme", []byte("v"))
	if err == nil {
		t.Fatal("zero keyring accepted Hash")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestKeyring_RotationEvent_NoKeyMaterial(t *testing.T) {
	t.Parallel()

	typ := reflect.TypeOf(RotationEvent{})
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Type.Kind() == reflect.Interface {
			t.Errorf("RotationEvent.%s: interface field allows arbitrary value leak", f.Name)
		}
		if f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8 {
			t.Errorf("RotationEvent.%s: []byte field allows key material leak", f.Name)
		}
	}
}

func TestKeyring_Rotate_DefensivelyCopiesKey(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	key := testKey("defensive-copy")
	if _, err := kr.Rotate("acme", key); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	before, err := kr.Hash("acme", []byte("v"))
	if err != nil {
		t.Fatalf("Hash before: %v", err)
	}

	for i := range key {
		key[i] = 0
	}

	after, err := kr.Hash("acme", []byte("v"))
	if err != nil {
		t.Fatalf("Hash after: %v", err)
	}
	if before != after {
		t.Errorf("caller-side mutation reached keyring: before=%q after=%q", before, after)
	}
}

func TestKeyring_Zero_RejectsAllMethods(t *testing.T) {
	t.Parallel()

	var kr MemoryKeyring
	checks := []func() error{
		func() error { _, e := kr.Hash("t", []byte("v")); return e },
		func() error { _, e := kr.HashAt("t", 1, []byte("v")); return e },
		func() error { _, e := kr.CurrentVersion("t"); return e },
		func() error { _, e := kr.Rotate("t", testKey("k")); return e },
	}
	for i, fn := range checks {
		err := fn()
		if err == nil {
			t.Errorf("check[%d] returned nil error", i)
			continue
		}
		var ce *core.Error
		if !errors.As(err, &ce) {
			t.Errorf("check[%d]: want *core.Error, got %T", i, err)
			continue
		}
		if ce.Code != core.INTERNAL_ERROR {
			t.Errorf("check[%d]: Code = %v, want INTERNAL_ERROR", i, ce.Code)
		}
	}
}

func TestKeyring_HashAt_UnknownTenant_ReturnsTypedError(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	_, err := kr.HashAt("ghost", 1, []byte("v"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestKeyring_Concurrent_RotateNewTenants_NoLost(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)

	const goroutines = 32
	var (
		start sync.WaitGroup
		done  sync.WaitGroup
	)
	start.Add(1)
	done.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer done.Done()
			start.Wait()
			if _, err := kr.Rotate("acme", testKey("k")); err != nil {
				t.Errorf("Rotate: %v", err)
			}
		}()
	}
	start.Done()
	done.Wait()

	v, err := kr.CurrentVersion("acme")
	if err != nil {
		t.Fatalf("CurrentVersion: %v", err)
	}
	if v != goroutines {
		t.Errorf("CurrentVersion = %d, want %d", v, goroutines)
	}
}

func TestKeyring_CurrentVersion_ReportsLatest(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	if _, err := kr.CurrentVersion("acme"); err == nil {
		t.Fatal("expected error for unknown tenant, got nil")
	}
	v1, err := kr.Rotate("acme", testKey("k1"))
	if err != nil {
		t.Fatalf("Rotate v1: %v", err)
	}
	got, err := kr.CurrentVersion("acme")
	if err != nil {
		t.Fatalf("CurrentVersion: %v", err)
	}
	if got != v1 {
		t.Errorf("CurrentVersion = %d, want %d", got, v1)
	}
	v2, err := kr.Rotate("acme", testKey("k2"))
	if err != nil {
		t.Fatalf("Rotate v2: %v", err)
	}
	got, err = kr.CurrentVersion("acme")
	if err != nil {
		t.Fatalf("CurrentVersion: %v", err)
	}
	if got != v2 {
		t.Errorf("CurrentVersion = %d, want %d (latest)", got, v2)
	}
}

func TestKeyring_Rotate_RejectsShortKey(t *testing.T) {
	t.Parallel()

	kr := NewMemoryKeyring(nil)
	for _, n := range []int{0, 1, 8, 16, 31} {
		key := make([]byte, n)
		_, err := kr.Rotate("acme", key)
		if err == nil {
			t.Errorf("Rotate accepted %d-byte key, want rejection", n)
			continue
		}
		var ce *core.Error
		if !errors.As(err, &ce) {
			t.Errorf("%d-byte key: want *core.Error, got %T", n, err)
			continue
		}
		if ce.Code != core.INVALID_QUERY {
			t.Errorf("%d-byte key: Code = %v, want INVALID_QUERY", n, ce.Code)
		}
		if ce.Message != "redaction_key_too_short" {
			t.Errorf("%d-byte key: Message = %q, want %q", n, ce.Message, "redaction_key_too_short")
		}
	}

	if _, err := kr.Rotate("acme", make([]byte, minKeyBytes)); err != nil {
		t.Errorf("Rotate rejected %d-byte (minimum) key: %v", minKeyBytes, err)
	}
}

func TestKeyring_Rotate_EmitPanicAbortsCommit(t *testing.T) {
	t.Parallel()

	var (
		emitCount  atomic.Int64
		panicArmed atomic.Bool
	)
	panicArmed.Store(true)
	emit := func(e RotationEvent) {
		emitCount.Add(1)
		if e.NewVersion == 2 && panicArmed.CompareAndSwap(true, false) {
			panic("simulated emit failure")
		}
	}
	kr := NewMemoryKeyring(emit)
	if _, err := kr.Rotate("acme", testKey("k1")); err != nil {
		t.Fatalf("Rotate v1: %v", err)
	}
	preHash, err := kr.Hash("acme", []byte("x"))
	if err != nil {
		t.Fatalf("Hash pre: %v", err)
	}
	preVersion, err := kr.CurrentVersion("acme")
	if err != nil {
		t.Fatalf("CurrentVersion pre: %v", err)
	}

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Error("expected panic from emit, got none")
			}
		}()
		_, _ = kr.Rotate("acme", testKey("k2"))
	}()

	postVersion, err := kr.CurrentVersion("acme")
	if err != nil {
		t.Fatalf("CurrentVersion post: %v", err)
	}
	if postVersion != preVersion {
		t.Errorf("CurrentVersion after panic = %d, want %d (commit must abort)", postVersion, preVersion)
	}
	postHash, err := kr.Hash("acme", []byte("x"))
	if err != nil {
		t.Fatalf("Hash post: %v", err)
	}
	if postHash != preHash {
		t.Errorf("hash changed after aborted rotation: pre=%q post=%q", preHash, postHash)
	}

	if _, err := kr.Rotate("acme", testKey("k3")); err != nil {
		t.Fatalf("Rotate after panic: %v (lock leaked?)", err)
	}
}
