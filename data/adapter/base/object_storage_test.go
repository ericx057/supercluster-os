package base

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func objectTestBase(t *testing.T) *BaseAdapter {
	t.Helper()
	obs := &internalStubObserver{}
	sbx := &internalStubSandbox{}
	b, err := NewBaseAdapter("test-object", WithObserver(obs), WithSandbox(sbx))
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return b
}

type internalStubObserver struct {
	mu   sync.Mutex
	logs []struct {
		msg   string
		attrs map[string]string
	}
}

func (o *internalStubObserver) RecordOp(_ context.Context, _ OpInfo) {}

func (o *internalStubObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, SpanCloser) {
	return ctx, SpanCloserFunc(func() {})
}

func (o *internalStubObserver) Log(_ context.Context, _ LogLevel, msg string, attrs map[string]string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := make(map[string]string, len(attrs))
	for k, v := range attrs {
		cp[k] = v
	}
	o.logs = append(o.logs, struct {
		msg   string
		attrs map[string]string
	}{msg: msg, attrs: cp})
}

type internalStubSandbox struct{}

func (s *internalStubSandbox) Run(ctx context.Context, _ Budget, fn func(ctx context.Context) error) error {
	return fn(ctx)
}

type stubObjectDriver struct{}

func (d *stubObjectDriver) Open(_ context.Context, _ core.ConnectionConfig) (core.Connection, error) {
	return nil, nil
}

func TestObjectStorageAdapter_NewReturnsNilWhenBaseNil(t *testing.T) {
	t.Parallel()
	result := NewObjectStorageAdapter(nil, &stubObjectDriver{})
	if result != nil {
		t.Fatal("expected nil when base is nil, got non-nil")
	}
}

func TestObjectStorageAdapter_NewReturnsNilWhenDriverNil(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)
	result := NewObjectStorageAdapter(b, nil)
	if result != nil {
		t.Fatal("expected nil when driver is nil, got non-nil")
	}
}

func TestObjectStorageAdapter_Defaults(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)
	a := NewObjectStorageAdapter(b, &stubObjectDriver{})
	if a == nil {
		t.Fatal("expected non-nil adapter")
	}
	if a.ListCap() != defaultListCap {
		t.Errorf("ListCap: got %d, want %d", a.ListCap(), defaultListCap)
	}
	if a.StreamThreshold() != defaultStreamThreshold {
		t.Errorf("StreamThreshold: got %d, want %d", a.StreamThreshold(), defaultStreamThreshold)
	}
}

func TestObjectStorageAdapter_OptionsOverride(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	t.Run("positive overrides", func(t *testing.T) {
		a := NewObjectStorageAdapter(b, &stubObjectDriver{},
			WithListCap(500),
			WithObjectStreamThreshold(2<<20),
		)
		if a.ListCap() != 500 {
			t.Errorf("ListCap: got %d, want 500", a.ListCap())
		}
		if a.StreamThreshold() != 2<<20 {
			t.Errorf("StreamThreshold: got %d, want %d", a.StreamThreshold(), 2<<20)
		}
	})

	t.Run("non-positive list cap falls back to default", func(t *testing.T) {
		a := NewObjectStorageAdapter(b, &stubObjectDriver{}, WithListCap(0))
		if a.ListCap() != defaultListCap {
			t.Errorf("ListCap: got %d, want %d", a.ListCap(), defaultListCap)
		}
	})

	t.Run("negative list cap falls back to default", func(t *testing.T) {
		a := NewObjectStorageAdapter(b, &stubObjectDriver{}, WithListCap(-1))
		if a.ListCap() != defaultListCap {
			t.Errorf("ListCap: got %d, want %d", a.ListCap(), defaultListCap)
		}
	})

	t.Run("non-positive stream threshold falls back to default", func(t *testing.T) {
		a := NewObjectStorageAdapter(b, &stubObjectDriver{}, WithObjectStreamThreshold(0))
		if a.StreamThreshold() != defaultStreamThreshold {
			t.Errorf("StreamThreshold: got %d, want %d", a.StreamThreshold(), defaultStreamThreshold)
		}
	})
}

func TestObjectStorageAdapter_PromotedBaseMethods_RemainAddressable(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)
	a := NewObjectStorageAdapter(b, &stubObjectDriver{})
	if a == nil {
		t.Fatal("expected non-nil adapter")
	}
	if got := a.AdapterID(); got != "test-object" {
		t.Errorf("AdapterID: got %q, want %q", got, "test-object")
	}
}

func TestPrefixScope_NewWithEmptyAllowed_ReturnsError(t *testing.T) {
	t.Parallel()
	_, err := NewPrefixScope(nil)
	if err == nil {
		t.Fatal("expected error for nil/empty allow list, got nil")
	}
	_, err2 := NewPrefixScope([]PrefixSpec{})
	if err2 == nil {
		t.Fatal("expected error for empty allow list, got nil")
	}
}

func TestPrefixScope_NewWithMalformedPrefix_Rejects(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		prefix string
	}{
		{"leading slash", "/data/"},
		{"path traversal", "../escape/"},
		{"embedded traversal", "ok/../escape/"},
		{"null byte", "data/\x00/"},
		{"missing trailing slash", "data"},
		{"empty prefix", ""},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewPrefixScope([]PrefixSpec{{Bucket: "b", Prefix: tc.prefix}})
			if err == nil {
				t.Errorf("prefix %q: expected error, got nil", tc.prefix)
			}
		})
	}
}

func TestPrefixScope_Check_AcceptsExactMatch(t *testing.T) {
	t.Parallel()
	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "mybucket", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}
	if err := scope.Check("mybucket", "data/file.csv"); err != nil {
		t.Errorf("expected nil, got %v", err)
	}
}

func TestPrefixScope_Check_AcceptsSubprefix(t *testing.T) {
	t.Parallel()
	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "mybucket", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}
	if err := scope.Check("mybucket", "data/nested/dir/file.parquet"); err != nil {
		t.Errorf("expected nil for sub-prefix, got %v", err)
	}
}

func TestPrefixScope_Check_RejectsSibling(t *testing.T) {
	t.Parallel()
	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "mybucket", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}
	err = scope.Check("mybucket", "data-export/file.csv")
	if err == nil {
		t.Fatal("expected denial for sibling prefix, got nil")
	}
	if !isError(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED, got %v", err)
	}
}

func TestPrefixScope_Check_RejectsCrossBucket(t *testing.T) {
	t.Parallel()
	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "mybucket", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}
	err = scope.Check("otherbucket", "data/file.csv")
	if err == nil {
		t.Fatal("expected denial for cross-bucket, got nil")
	}
	if !isError(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED, got %v", err)
	}
}

func TestEncryptionPolicy_RestrictedRequiresKMSMode(t *testing.T) {
	t.Parallel()
	_, err := NewEncryptionPolicy(true, "sse-s3", "arn:aws:kms:us-east-1:123:key/abc")
	if err == nil {
		t.Fatal("expected error for restricted + non-KMS mode")
	}
	if !isError(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED, got %v", err)
	}
}

func TestEncryptionPolicy_RestrictedRequiresKMSARN(t *testing.T) {
	t.Parallel()
	_, err := NewEncryptionPolicy(true, "sse-kms", "")
	if err == nil {
		t.Fatal("expected error for restricted + empty KMS ARN")
	}
	if !isError(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED, got %v", err)
	}
}

func TestEncryptionPolicy_NonRestrictedAllowsSSES3(t *testing.T) {
	t.Parallel()
	policy, err := NewEncryptionPolicy(false, "sse-s3", "")
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if err := policy.CheckWrite(); err != nil {
		t.Errorf("CheckWrite: expected nil, got %v", err)
	}
}

func TestObjectLockPolicy_NilChecker_NilResult(t *testing.T) {
	t.Parallel()
	policy := ObjectLockPolicy{Checker: nil}
	err := policy.CheckWrite(context.Background(), "bucket", "key/file")
	if err != nil {
		t.Errorf("expected nil for nil checker, got %v", err)
	}
}

func TestObjectLockPolicy_DelegatesToChecker(t *testing.T) {
	t.Parallel()
	lockErr := core.New(core.PERMISSION_DENIED, "object_locked")
	checker := func(_ context.Context, bucket, key string) error {
		if bucket == "locked-bucket" && key == "protected/file" {
			return lockErr
		}
		return nil
	}
	policy := ObjectLockPolicy{Checker: checker}

	t.Run("locked object denied", func(t *testing.T) {
		err := policy.CheckWrite(context.Background(), "locked-bucket", "protected/file")
		if err == nil {
			t.Fatal("expected error for locked object")
		}
	})
	t.Run("unlocked object allowed", func(t *testing.T) {
		err := policy.CheckWrite(context.Background(), "other-bucket", "other/file")
		if err != nil {
			t.Errorf("expected nil for unlocked object, got %v", err)
		}
	})
}

func TestEgressAccount_Record_Atomic(t *testing.T) {
	t.Parallel()
	const goroutines = 1000
	const bytesEach = 1024
	ea := NewEgressAccount()

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			ea.Record("tenant1", "source1", bytesEach)
		}()
	}
	wg.Wait()

	snap := ea.Snapshot()
	want := int64(goroutines * bytesEach)
	if got := snap["tenant1|source1"]; got != want {
		t.Errorf("Snapshot: got %d, want %d", got, want)
	}
}

func TestEgressAccount_Snapshot_ImmutableCopy(t *testing.T) {
	t.Parallel()
	ea := NewEgressAccount()
	ea.Record("t", "s", 100)
	snap := ea.Snapshot()
	snap["t|s"] = 99999
	snap2 := ea.Snapshot()
	if snap2["t|s"] != 100 {
		t.Errorf("Snapshot mutated original: got %d, want 100", snap2["t|s"])
	}
}

type egressTestObserver struct {
	mu    sync.Mutex
	calls []map[string]string
}

func (e *egressTestObserver) RecordOp(_ context.Context, _ OpInfo) {}

func (e *egressTestObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, SpanCloser) {
	return ctx, SpanCloserFunc(func() {})
}

func (e *egressTestObserver) Log(_ context.Context, _ LogLevel, msg string, attrs map[string]string) {
	if msg != "data_egress" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := make(map[string]string, len(attrs))
	for k, v := range attrs {
		cp[k] = v
	}
	e.calls = append(e.calls, cp)
}

func (e *egressTestObserver) snapshot() []map[string]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]map[string]string, len(e.calls))
	copy(out, e.calls)
	return out
}

func TestEgressAccount_Observer_EmitsOnRecord(t *testing.T) {
	t.Parallel()
	obs := &egressTestObserver{}
	ea := NewEgressAccount()
	ea.AttachObserver(obs)
	ea.Record("tenantA", "srcB", 512)

	calls := obs.snapshot()
	if len(calls) != 1 {
		t.Fatalf("expected 1 observer call, got %d", len(calls))
	}
	attrs := calls[0]
	if attrs["tenant"] != "tenantA" {
		t.Errorf("tenant: got %q, want %q", attrs["tenant"], "tenantA")
	}
	if attrs["source"] != "srcB" {
		t.Errorf("source: got %q, want %q", attrs["source"], "srcB")
	}
	if attrs["bytes"] != "512" {
		t.Errorf("bytes: got %q, want %q", attrs["bytes"], "512")
	}
	if attrs["op"] == "" {
		t.Error("op: expected non-empty")
	}
}

func TestGate_PrefixDeny_NoEncryptionCheck(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	encPol, err := NewEncryptionPolicy(true, "sse-kms", "arn:aws:kms:us-east-1:123:key/abc")
	if err != nil {
		t.Fatalf("NewEncryptionPolicy: %v", err)
	}

	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "allowed-bucket", Prefix: "allowed/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}

	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithPrefixScope(scope),
		WithEncryptionPolicy(encPol),
	)

	err = a.Gate(context.Background(), "wrong-bucket", "allowed/key", "put")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !isError(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED from prefix check, got %v", err)
	}
	var ce *core.Error
	if errors.As(err, &ce) && ce.Message != "object_storage_prefix_denied" {
		t.Errorf("expected prefix-denied token, got %q", ce.Message)
	}
}

func TestGate_ReadOp_SkipsEncryptionAndLock(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	encPol, err := NewEncryptionPolicy(true, "sse-kms", "arn:aws:kms:us-east-1:123:key/abc")
	if err != nil {
		t.Fatalf("NewEncryptionPolicy: %v", err)
	}

	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "bkt", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}

	lockChecker := LockChecker(func(_ context.Context, _, _ string) error {
		return core.New(core.PERMISSION_DENIED, "object_locked")
	})

	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithPrefixScope(scope),
		WithEncryptionPolicy(encPol),
		WithObjectLockPolicy(ObjectLockPolicy{Checker: lockChecker}),
	)

	if err := a.Gate(context.Background(), "bkt", "data/file", "get"); err != nil {
		t.Errorf("Gate(get): expected nil, got %v", err)
	}
	if err := a.Gate(context.Background(), "bkt", "data/file", "list"); err != nil {
		t.Errorf("Gate(list): expected nil, got %v", err)
	}
	if err := a.Gate(context.Background(), "bkt", "data/file", "head"); err != nil {
		t.Errorf("Gate(head): expected nil, got %v", err)
	}
}

func TestGate_WriteOp_RunsAllThree(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	encPol, err := NewEncryptionPolicy(false, "sse-s3", "")
	if err != nil {
		t.Fatalf("NewEncryptionPolicy: %v", err)
	}

	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "bkt", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}

	lockChecker := LockChecker(func(_ context.Context, _, _ string) error {
		return nil
	})

	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithPrefixScope(scope),
		WithEncryptionPolicy(encPol),
		WithObjectLockPolicy(ObjectLockPolicy{Checker: lockChecker}),
	)

	for _, op := range []string{"put", "delete", "copy"} {
		op := op
		t.Run(op, func(t *testing.T) {
			if err := a.Gate(context.Background(), "bkt", "data/file", op); err != nil {
				t.Errorf("Gate(%s): expected nil, got %v", op, err)
			}
		})
	}
}

func TestGate_WriteOp_LockBlocks(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	encPol, err := NewEncryptionPolicy(false, "sse-s3", "")
	if err != nil {
		t.Fatalf("NewEncryptionPolicy: %v", err)
	}

	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "bkt", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}

	lockErr := core.New(core.PERMISSION_DENIED, "object_locked")
	lockChecker := LockChecker(func(_ context.Context, _, _ string) error {
		return lockErr
	})

	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithPrefixScope(scope),
		WithEncryptionPolicy(encPol),
		WithObjectLockPolicy(ObjectLockPolicy{Checker: lockChecker}),
	)

	err = a.Gate(context.Background(), "bkt", "data/file", "put")
	if err == nil {
		t.Fatal("expected error from lock check, got nil")
	}
	if err.Error() != lockErr.Error() {
		t.Errorf("expected lock error %v, got %v", lockErr, err)
	}
}

func TestObjectStorageAdapter_Accessors(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "b", Prefix: "d/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}
	encPol, err := NewEncryptionPolicy(false, "sse-s3", "")
	if err != nil {
		t.Fatalf("NewEncryptionPolicy: %v", err)
	}
	lockPol := ObjectLockPolicy{}
	obs := &internalStubObserver{}
	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithPrefixScope(scope),
		WithEncryptionPolicy(encPol),
		WithObjectLockPolicy(lockPol),
		WithEgressObserver(obs),
	)
	if a.Driver() == nil {
		t.Error("Driver: expected non-nil")
	}
	_ = a.PrefixScope()
	_ = a.EncryptionPolicy()
	_ = a.ObjectLockPolicy()
	if a.Egress() == nil {
		t.Error("Egress: expected non-nil")
	}
}

func TestEncryptionPolicy_CheckWrite_Restricted(t *testing.T) {
	t.Parallel()
	encPol, err := NewEncryptionPolicy(true, "sse-kms", "arn:aws:kms:us-east-1:123:key/abc")
	if err != nil {
		t.Fatalf("NewEncryptionPolicy: %v", err)
	}
	if err := encPol.CheckWrite(); err != nil {
		t.Errorf("CheckWrite on valid restricted policy: got %v, want nil", err)
	}
}

func TestWithEgressObserver_WiresObserver(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)
	obs := &egressTestObserver{}
	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithEgressObserver(obs),
	)
	a.Egress().Record("t", "s", 256)
	calls := obs.snapshot()
	if len(calls) != 1 {
		t.Fatalf("expected 1 egress event, got %d", len(calls))
	}
}

func TestPrefixScope_PercentEncodedTraversal_Rejected(t *testing.T) {
	t.Parallel()
	_, err := NewPrefixScope([]PrefixSpec{{Bucket: "b", Prefix: "%2E%2E/escape/"}})
	if err == nil {
		t.Fatal("expected error for percent-encoded traversal")
	}
}

func TestPrefixScope_DoubleEncodedPercent_Rejected(t *testing.T) {
	t.Parallel()
	_, err := NewPrefixScope([]PrefixSpec{{Bucket: "b", Prefix: "data/%252E/"}})
	if err == nil {
		t.Fatal("expected error for double-encoded percent")
	}
}

func TestPrefixScope_MalformedPercent_Rejected(t *testing.T) {
	t.Parallel()
	_, err := NewPrefixScope([]PrefixSpec{{Bucket: "b", Prefix: "data/%ZZfoo/"}})
	if err == nil {
		t.Fatal("expected error for malformed percent sequence")
	}
}

func TestGate_WriteOp_EncryptionBlocks(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)

	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "bkt", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}

	badEncPol := EncryptionPolicy{
		restricted: true,
		sseMode:    "sse-s3",
		kmsKeyARN:  "",
	}

	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithPrefixScope(scope),
		WithEncryptionPolicy(badEncPol),
	)

	err = a.Gate(context.Background(), "bkt", "data/file", "put")
	if err == nil {
		t.Fatal("expected error from encryption check, got nil")
	}
	if !isError(err, core.PERMISSION_DENIED) {
		t.Errorf("expected PERMISSION_DENIED from encryption check, got %v", err)
	}
}

func TestWithEgressObserver_WiresObserverOnDefaultAccount(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)
	obs := &egressTestObserver{}
	a := NewObjectStorageAdapter(b, &stubObjectDriver{},
		WithEgressObserver(obs),
	)
	if a.Egress() == nil {
		t.Fatal("Egress: expected non-nil after WithEgressObserver")
	}
	a.Egress().Record("t", "s", 1)
	if len(obs.snapshot()) != 1 {
		t.Error("expected 1 event after Record")
	}
}

func TestGate_UnknownOp_RejectsWithInvalidQuery(t *testing.T) {
	t.Parallel()
	b := objectTestBase(t)
	scope, err := NewPrefixScope([]PrefixSpec{{Bucket: "bkt", Prefix: "data/"}})
	if err != nil {
		t.Fatalf("NewPrefixScope: %v", err)
	}
	a := NewObjectStorageAdapter(b, &stubObjectDriver{}, WithPrefixScope(scope))

	cases := []struct {
		name string
		op   string
	}{
		{"unknown word", "explode"},
		{"empty string", ""},
		{"mixed case", "GET"},
		{"whitespace", " get"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := a.Gate(context.Background(), "bkt", "data/file", tc.op)
			if err == nil {
				t.Fatalf("op=%q: expected INVALID_QUERY error, got nil", tc.op)
			}
			if !isError(err, core.INVALID_QUERY) {
				t.Errorf("op=%q: expected INVALID_QUERY, got %v", tc.op, err)
			}
			var ce *core.Error
			if errors.As(err, &ce) && ce.Message != "object_storage_gate_unknown_op" {
				t.Errorf("op=%q: expected token %q, got %q", tc.op, "object_storage_gate_unknown_op", ce.Message)
			}
		})
	}
}

func TestEgressAccount_ObserverRace_AttachWhileRecording(t *testing.T) {
	t.Parallel()
	ea := NewEgressAccount()

	obs := &egressTestObserver{}
	const goroutines = 50
	const iters = 200

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				ea.Record("t", "s", 1)
				runtime.Gosched()
			}
		}()
	}

	for i := 0; i < iters; i++ {
		ea.AttachObserver(obs)
		runtime.Gosched()
		ea.AttachObserver(nil)
		runtime.Gosched()
	}

	wg.Wait()
}

func isError(err error, code core.ErrorCode) bool {
	if err == nil {
		return false
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		return false
	}
	return ce.Code == code
}
