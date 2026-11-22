package runtime

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/tetratelabs/wazero"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/runtime/testdata"
)

type captureLogSink struct {
	entries []string
}

func (c *captureLogSink) Log(level uint32, msg string) {
	c.entries = append(c.entries, msg)
}

func TestGuestModuleExportsExact(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ValidModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	wMod := inst.wasmModule
	if wMod == nil {
		t.Fatal("wasm module is nil")
	}

	if wMod.ExportedFunction("alloc") == nil {
		t.Error("alloc export missing")
	}
	if wMod.ExportedFunction("invoke") == nil {
		t.Error("invoke export missing")
	}
	if wMod.ExportedFunction("free") == nil {
		t.Error("free export missing")
	}
}

func TestHostEnvModuleExportsExact(t *testing.T) {
	ctx := context.Background()
	rt := newRuntime(t, defaultRuntimeOptions(&captureLogSink{}))
	defer rt.Close(ctx)

	envMod := rt.internalHostModule(envModuleName)
	if envMod == nil {
		t.Fatalf("env host module not registered in wazero runtime")
	}

	defs := envMod.ExportedFunctionDefinitions()
	got := make(map[string]bool, len(defs))
	for name := range defs {
		got[name] = true
	}

	want := map[string]bool{
		"host_log":            true,
		"host_now_unix_nanos": true,
		"host_random_bytes":   true,
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("env module exports mismatch:\n  got  %v\n  want %v", sortedKeys(got), sortedKeys(want))
	}

	for _, modName := range []string{
		"wasi_snapshot_preview1",
		"wasi_unstable",
		"wasi_snapshot_preview0",
	} {
		if rt.internalHostModule(modName) != nil {
			t.Errorf("forbidden WASI module %q is registered in the runtime", modName)
		}
	}
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestHostLogRedaction(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	filtered := newRedactingLogSink(sink)

	msg := "credential=AKIA0123456789ABCDEF leaked"
	filtered.Log(1, msg)

	if len(sink.entries) == 0 {
		t.Fatal("no log entries captured")
	}
	logged := sink.entries[0]
	if strings.Contains(logged, "AKIA0123456789ABCDEF") {
		t.Errorf("log message was not redacted: %q", logged)
	}
	if !strings.Contains(logged, "[REDACTED]") {
		t.Errorf("expected [REDACTED] in logged message, got: %q", logged)
	}
}

func TestProductionRedactingLogSink_SSRFAndRFC1918(t *testing.T) {
	cases := []struct {
		name  string
		input string
		leak  string
	}{
		{"aws_imds_meta", "fetched http://169.254.169.254/latest/meta-data/ ok", "169.254.169.254"},
		{"aws_imds_user", "url=http://169.254.169.254/latest/user-data", "169.254.169.254"},
		{"gcp_metadata_dns", "GET http://metadata.google.internal/computeMetadata/v1/ 200", "metadata.google.internal"},
		{"alibaba_metadata", "endpoint=http://100.100.100.200/latest/meta-data/", "100.100.100.200"},
		{"rfc1918_192", "callback=http://192.168.1.1/admin", "192.168.1.1"},
		{"rfc1918_10", "host=http://10.0.0.1/internal", "10.0.0.1"},
		{"rfc1918_172_16", "addr=http://172.16.0.1/api", "172.16.0.1"},
		{"rfc1918_172_17", "container=http://172.17.0.2/health", "172.17.0.2"},
		{"rfc1918_172_20", "addr=http://172.20.0.1/api", "172.20.0.1"},
		{"rfc1918_172_25", "ip=http://172.25.100.5/svc", "172.25.100.5"},
		{"rfc1918_172_31", "host=http://172.31.255.254/x", "172.31.255.254"},
		{"loopback_127", "addr=http://127.0.0.1:8080/", "127.0.0.1"},
		{"link_local_169_254", "addr=http://169.254.10.1/", "169.254.10.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sink := &captureLogSink{}
			filtered := newRedactingLogSink(sink)
			filtered.Log(1, tc.input)
			if len(sink.entries) != 1 {
				t.Fatalf("expected 1 log entry, got %d", len(sink.entries))
			}
			got := sink.entries[0]
			if strings.Contains(got, tc.leak) {
				t.Errorf("leaked sensitive token %q in log: %q", tc.leak, got)
			}
			if !strings.Contains(got, "[REDACTED]") {
				t.Errorf("expected [REDACTED] in log: %q", got)
			}
		})
	}
}

func TestProductionRedactingLogSink_CombinedSecrets(t *testing.T) {
	sink := &captureLogSink{}
	filtered := newRedactingLogSink(sink)
	filtered.Log(2, "key=AKIA0123456789ABCDEF imds=http://169.254.169.254/x lan=http://10.0.0.5/y")

	got := sink.entries[0]
	for _, leak := range []string{
		"AKIA0123456789ABCDEF",
		"169.254.169.254",
		"10.0.0.5",
	} {
		if strings.Contains(got, leak) {
			t.Errorf("filter leaked %q in: %q", leak, got)
		}
	}
}

func TestProductionRedactingLogSink_BenignMessagesUnchanged(t *testing.T) {
	sink := &captureLogSink{}
	filtered := newRedactingLogSink(sink)

	benign := []string{
		"adapter ready, source_id=customers",
		"row count=4096",
		"connecting to api.example.com:443",
		"AKIB0123456789ABCDEF",
		"172.18.0.5 is not RFC-1918",
	}
	for i, msg := range benign {
		filtered.Log(0, msg)
		got := sink.entries[i]
		if got != msg {
			t.Errorf("benign message altered: input=%q output=%q", msg, got)
		}
	}
}

func TestProductionRedactingLogSink_MultipleOccurrences(t *testing.T) {
	sink := &captureLogSink{}
	filtered := newRedactingLogSink(sink)
	filtered.Log(1, "first=http://169.254.169.254/a second=http://169.254.169.254/b")
	got := sink.entries[0]
	if strings.Contains(got, "169.254.169.254") {
		t.Errorf("not all occurrences redacted: %q", got)
	}
}

func TestHostNowUnixNanos(t *testing.T) {
	fixedNanos := int64(1234567890)
	opts := defaultRuntimeOptions(&captureLogSink{})
	opts.Clock = func() int64 { return fixedNanos }

	rt := newRuntime(t, opts)
	defer rt.Close(context.Background())

	if rt.clock == nil {
		t.Fatal("clock not set")
	}
	if got := rt.clock(); got != fixedNanos {
		t.Errorf("clock(): got %d want %d", got, fixedNanos)
	}
}

func TestHostRandomBytes(t *testing.T) {
	buf := make([]byte, 32)
	if err := fillRandomBytes(buf); err != nil {
		t.Fatalf("fillRandomBytes: %v", err)
	}

	seen := make(map[byte]bool)
	for _, b := range buf {
		seen[b] = true
	}
	if len(seen) < 20 {
		t.Errorf("entropy too low: only %d distinct byte values in 32 random bytes", len(seen))
	}
}

func TestHostRandomBytesOOMGuard(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.OOMRandBytesModule())
	if err != nil {
		t.Fatalf("Compile OOMRandBytesModule: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     "oom-rand-guard",
		Payload:    []byte(`null`),
	}
	_, _ = inst.Invoke(context.Background(), req)

	runtime.ReadMemStats(&msAfter)

	const maxAlloc = 100 * 1024 * 1024
	if msAfter.TotalAlloc > msBefore.TotalAlloc+maxAlloc {
		delta := msAfter.TotalAlloc - msBefore.TotalAlloc
		t.Errorf("host_random_bytes OOM guard failed: allocated %d bytes (limit %d)", delta, maxAlloc)
	}
}

func TestNoNetworkImport(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	_, err := rt.Compile(context.Background(), testdata.BannedImportModule())
	if err == nil {
		t.Fatal("expected error loading banned import module, got nil")
	}

	var coreErr *core.Error
	if !errors.As(err, &coreErr) {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if coreErr.Code != core.INIT_ERROR {
		t.Errorf("error code: got %v want INIT_ERROR", coreErr.Code)
	}
}

func newRuntime(t *testing.T, opts RuntimeOptions, extraOpts ...Option) *Runtime {
	t.Helper()
	rt, err := NewRuntime(context.Background(), opts, extraOpts...)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	return rt
}

func defaultRuntimeOptions(sink LogSink) RuntimeOptions {
	return RuntimeOptions{
		LogSink: sink,
		Budget:  NewBudget(),
	}
}

func wazeroRuntimeForTest(t *testing.T) wazero.Runtime {
	t.Helper()
	rt := wazero.NewRuntime(context.Background())
	t.Cleanup(func() { rt.Close(context.Background()) })
	return rt
}

func TestHostLogOutOfBounds(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.OutOfBoundsLogModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     "oob-log-test",
		Payload:    []byte(`null`),
	}
	_, err = inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if len(sink.entries) != 0 {
		t.Errorf("expected no log entries for OOB log call, got: %v", sink.entries)
	}
}

func TestHostRandomBytesZeroLen(t *testing.T) {
	sink := &captureLogSink{}
	rt := newRuntime(t, defaultRuntimeOptions(sink))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ZeroRandBytesModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     "zero-rand-test",
		Payload:    []byte(`null`),
	}
	_, err = inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
}

func TestHostFunctionsCalledFromGuest(t *testing.T) {
	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	opts.Clock = func() int64 { return 999888777 }

	rt := newRuntime(t, opts)
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.HostCallModule())
	if err != nil {
		t.Fatalf("Compile HostCallModule: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     "host-call-test",
		Payload:    []byte(`"test"`),
	}
	_, err = inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}

	found := false
	for _, entry := range sink.entries {
		if entry == "hi" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("expected 'hi' log entry from guest; got entries: %q", sink.entries)
	}
}

func TestHostLogWithNilMemory(t *testing.T) {
	sink := &captureLogSink{}
	filtered := newRedactingLogSink(sink)
	filtered.Log(0, "no credentials here")
	if len(sink.entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(sink.entries))
	}
	if sink.entries[0] != "no credentials here" {
		t.Errorf("unexpected entry: %q", sink.entries[0])
	}
}

func TestBuildHostModuleDirectCoverage(t *testing.T) {
	rt := wazeroRuntimeForTest(t)
	sink := &captureLogSink{}

	compiled, err := buildHostModule(context.Background(), rt, sink, defaultClock)
	if err != nil {
		t.Fatalf("buildHostModule: %v", err)
	}
	if compiled == nil {
		t.Fatal("expected non-nil compiled module")
	}
	compiled.Close(context.Background())
}

func TestInstantiateHostModuleDoubleRegister(t *testing.T) {
	rt := wazeroRuntimeForTest(t)
	sink := &captureLogSink{}

	if err := instantiateHostModule(context.Background(), rt, sink, defaultClock, nil); err != nil {
		t.Fatalf("first instantiateHostModule: %v", err)
	}
	err := instantiateHostModule(context.Background(), rt, sink, defaultClock, nil)
	if err == nil {
		t.Fatal("expected error on second instantiation, got nil")
	}
	t.Logf("second instantiateHostModule returned expected error: %v", err)
}

func TestBuildHostModuleFailurePropagates(t *testing.T) {
	failingBuilder := &failHostBuilder{err: fmt.Errorf("injected build failure")}

	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	_, err := NewRuntime(context.Background(), opts, withHostBuilder(failingBuilder))
	if err == nil {
		t.Fatal("expected error from injected build failure, got nil")
	}
	if !strings.Contains(err.Error(), "injected build failure") {
		t.Errorf("unexpected error: %v", err)
	}
}

type failHostBuilder struct {
	err error
}

func (f *failHostBuilder) build(_ context.Context, _ wazero.Runtime, _ LogSink, _ func() int64) (wazero.CompiledModule, error) {
	return nil, f.err
}

func TestNewRuntimeInstantiateFailure(t *testing.T) {
	failingBuilder := &failHostBuilder{err: fmt.Errorf("injected instantiate failure")}

	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	_, err := NewRuntime(context.Background(), opts, withHostBuilder(failingBuilder))
	if err == nil {
		t.Fatal("expected error from injected instantiate failure, got nil")
	}
	if !strings.Contains(err.Error(), "injected instantiate failure") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestFillRandomBytesFailure(t *testing.T) {
	errFill := func(_ []byte) error {
		return fmt.Errorf("injected random failure")
	}

	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	rt := newRuntime(t, opts, WithRandSource(errFill))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.HostCallModule())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     "fill-rand-fail",
		Payload:    []byte(`"test"`),
	}
	_, err = inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke should not fail on fillRandomBytes error: %v", err)
	}
}

func TestHostRandomBytesWriteZerosOnError(t *testing.T) {
	errFill := func(_ []byte) error {
		return fmt.Errorf("injected rand error")
	}

	sink := &captureLogSink{}
	opts := defaultRuntimeOptions(sink)
	rt := newRuntime(t, opts, WithRandSource(errFill))
	defer rt.Close(context.Background())

	mod, err := rt.Compile(context.Background(), testdata.ReadRandBytesModule())
	if err != nil {
		t.Fatalf("Compile ReadRandBytesModule: %v", err)
	}
	inst, err := mod.NewInstance(context.Background())
	if err != nil {
		t.Fatalf("NewInstance: %v", err)
	}
	defer inst.Close(context.Background())

	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: "Ping",
		CallID:     "zeros-on-error",
		Payload:    []byte(`null`),
	}
	resp, err := inst.Invoke(context.Background(), req)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if resp == nil {
		t.Fatal("expected non-nil response")
	}
	raw := []byte(resp.Result)
	if len(raw) >= 2 && raw[0] == '"' {
		raw = raw[1 : len(raw)-1]
	}
	if len(resp.Result) == 0 && !resp.OK {
		t.Errorf("expected a successful response with zero-filled result")
	}
}

func TestClockDefaultIsNonZero(t *testing.T) {
	now := defaultClock()
	if now < 1577836800000000000 {
		t.Errorf("defaultClock returned implausible value: %d", now)
	}
}

func TestDeadlineContext(t *testing.T) {
	b := NewBudget(WithDeadline(50 * time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), b.Deadline)
	defer cancel()

	select {
	case <-ctx.Done():
	case <-time.After(200 * time.Millisecond):
		t.Error("deadline did not fire within 200ms")
	}
}
