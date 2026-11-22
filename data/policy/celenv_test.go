package policy

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/cel-go/cel"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func mustEval(t *testing.T, env *CELEnvironment, expr string, ec ExpressionContext, want bool) {
	t.Helper()
	got, err := env.Eval(context.Background(), expr, ec)
	if err != nil {
		t.Fatalf("Eval(%q) error: %v", expr, err)
	}
	if got != want {
		t.Fatalf("Eval(%q) = %v; want %v", expr, got, want)
	}
}

func newTestEnv(t *testing.T, opts ...CELOption) *CELEnvironment {
	t.Helper()
	base := []CELOption{
		WithCELTimeout(50 * time.Millisecond),
		WithRegionResolver(func(tenant string) (string, error) {
			if tenant == "acme" {
				return "us-east-1", nil
			}
			return "", errors.New("unknown tenant " + tenant)
		}),
		WithTagCatalog(func(name string) (string, error) {
			if name == "pii_ssn" {
				return "RESTRICTED", nil
			}
			return "", errors.New("unknown tag " + name)
		}),
	}
	env, err := NewCELEnvironment(append(base, opts...)...)
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	return env
}

func TestCEL_Eval_LiteralComparisonIsTrue(t *testing.T) {
	env := newTestEnv(t)
	mustEval(t, env, "1 < 2", ExpressionContext{}, true)
}

func TestCEL_Eval_OpVerb(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{Op: Operation{Verb: VerbRead}}
	mustEval(t, env, "op.verb == 'read'", ec, true)
}

func TestCEL_Eval_CallerTenant(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{Caller: Caller{TenantID: "acme"}}
	mustEval(t, env, "caller.tenant_id == 'acme'", ec, true)
}

func TestCEL_Eval_RowAmount(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{Row: map[string]string{"amount": "500"}}
	mustEval(t, env, "row['amount'] == '500'", ec, true)
}

func TestCEL_Eval_NowMacro(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{Now: time.Date(2026, 5, 30, 0, 0, 0, 0, time.UTC)}
	mustEval(t, env, "now > timestamp('2026-01-01T00:00:00Z')", ec, true)
}

func TestCEL_Eval_RegexMatch(t *testing.T) {
	env := newTestEnv(t)
	mustEval(t, env, "regex.match('ledger_.*', 'ledger_2026')", ExpressionContext{}, true)
	mustEval(t, env, "regex.match('ledger_.*', 'nope')", ExpressionContext{}, false)
}

func TestCEL_Eval_SetContains(t *testing.T) {
	env := newTestEnv(t)
	mustEval(t, env, "set.contains(['a','b','c'], 'b')", ExpressionContext{}, true)
	mustEval(t, env, "set.contains(['a','b','c'], 'z')", ExpressionContext{}, false)
}

func TestCEL_Eval_TenantRegion(t *testing.T) {
	env := newTestEnv(t)
	mustEval(t, env, "tenant.region('acme') == 'us-east-1'", ExpressionContext{}, true)
	if _, err := env.Eval(context.Background(), "tenant.region('ghost') == ''", ExpressionContext{}); err == nil {
		t.Fatal("expected error for unknown tenant; got nil")
	} else if !strings.Contains(err.Error(), "ghost") {
		t.Fatalf("expected error to mention 'ghost', got %v", err)
	}
}

func TestCEL_Eval_PolicyTag(t *testing.T) {
	env := newTestEnv(t)
	mustEval(t, env, "policy.tag('pii_ssn') == 'RESTRICTED'", ExpressionContext{}, true)
	if _, err := env.Eval(context.Background(), "policy.tag('nope') == ''", ExpressionContext{}); err == nil {
		t.Fatal("expected error for unknown tag; got nil")
	} else if !strings.Contains(err.Error(), "nope") {
		t.Fatalf("expected error to mention 'nope', got %v", err)
	}
}

func TestCEL_Reject_NetworkFunctions(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Compile("http.get('http://x')")
	if err == nil {
		t.Fatal("expected compile error for http.get; got nil")
	}
	if !strings.Contains(err.Error(), "http") {
		t.Fatalf("expected error to mention 'http', got %v", err)
	}
}

func TestCEL_Reject_FileFunctions(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Compile("os.read('/etc/passwd')")
	if err == nil {
		t.Fatal("expected compile error for os.read; got nil")
	}
}

func TestCEL_Reject_UnknownIdentifier(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Compile("wat == 1")
	if err == nil {
		t.Fatal("expected compile error for unknown identifier 'wat'; got nil")
	}
	if !strings.Contains(err.Error(), "wat") {
		t.Fatalf("expected error to mention 'wat', got %v", err)
	}
}

func TestCEL_Timeout_HardBudget_Returns_ErrPolicyTimeout(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(1 * time.Nanosecond))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	start := time.Now()
	_, err = env.Eval(context.Background(), "1 < 2", ExpressionContext{})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected POLICY_TIMEOUT, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.POLICY_TIMEOUT {
		t.Fatalf("expected core.POLICY_TIMEOUT, got %v (type %T)", err, err)
	}
	if elapsed > 5*time.Millisecond {
		t.Fatalf("timeout took %v; budget is 1ns + jitter, ceiling 5ms", elapsed)
	}
}

func TestCEL_Timeout_ParentContextCancelled_ShortCircuits(t *testing.T) {
	env := newTestEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, err := env.Eval(ctx, "1 < 2", ExpressionContext{})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected cancellation error, got nil")
	}
	var cerr *core.Error
	if errors.As(err, &cerr) {
		if cerr.Code != core.CONTEXT_CANCELED {
			t.Fatalf("expected core.CONTEXT_CANCELED, got %v", cerr.Code)
		}
	} else if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected core.CONTEXT_CANCELED or context.Canceled, got %v (type %T)", err, err)
	}
	if elapsed > 5*time.Millisecond {
		t.Fatalf("cancellation took %v; should be near-instant, ceiling 5ms", elapsed)
	}
}

func TestCEL_RateVar_Available(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{Rate: map[string]int64{"reads_per_min": 50}}
	mustEval(t, env, "rate['reads_per_min'] < 100", ec, true)
}

func TestCEL_CostVar_Available(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{Cost: map[string]int64{"bytes": 2_000_000}}
	mustEval(t, env, "cost['bytes'] > 1000000", ec, true)
}

func TestCEL_Cost_Nil_DoesNotPanic(t *testing.T) {
	env := newTestEnv(t)
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic on nil Cost: %v", r)
		}
	}()
	_, err := env.Eval(context.Background(), "cost['bytes'] == 0", ExpressionContext{})
	if err != nil {
		t.Logf("nil Cost yielded error (acceptable): %v", err)
	}
}

func TestCEL_DefaultTimeout_Is_1ms(t *testing.T) {
	if DefaultCELTimeout != time.Millisecond {
		t.Fatalf("DefaultCELTimeout = %v; want 1ms", DefaultCELTimeout)
	}
}

func TestCELInternal_WithCELTimeout_RejectsNonPositive(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(0), WithCELTimeout(-time.Second))
	if err != nil {
		t.Fatalf("NewCELEnvironment: %v", err)
	}
	if env.timeout != DefaultCELTimeout {
		t.Fatalf("timeout = %v; want default %v", env.timeout, DefaultCELTimeout)
	}
}

func TestCELInternal_Compile_Cache(t *testing.T) {
	env := newTestEnv(t)
	p1, err := env.Compile("1 < 2")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := env.Compile("1 < 2")
	if err != nil {
		t.Fatal(err)
	}
	if p1 == nil || p2 == nil {
		t.Fatal("expected non-nil programs")
	}
}

func TestCELInternal_Compile_SyntaxError(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Compile("1 +")
	if err == nil {
		t.Fatal("expected compile error for syntax fault, got nil")
	}
	if !strings.Contains(err.Error(), "1 +") {
		t.Fatalf("expected error to embed expression, got %v", err)
	}
}

func TestCELInternal_Eval_NonBoolResult(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Eval(context.Background(), "1 + 2", ExpressionContext{})
	if err == nil {
		t.Fatal("expected non-bool result error, got nil")
	}
	if !strings.Contains(err.Error(), "want bool") {
		t.Fatalf("expected error to mention want bool, got %v", err)
	}
}

func TestCELInternal_Eval_PreCancelledParent(t *testing.T) {
	env := newTestEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := env.Eval(ctx, "1 < 2", ExpressionContext{})
	if err == nil {
		t.Fatal("expected CONTEXT_CANCELED error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) || cerr.Code != core.CONTEXT_CANCELED {
		t.Fatalf("expected core.CONTEXT_CANCELED, got %v (type %T)", err, err)
	}
}

func TestCELInternal_Eval_DeadlineExceededParent(t *testing.T) {
	env := newTestEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
	defer cancel()
	time.Sleep(2 * time.Millisecond)
	_, err := env.Eval(ctx, "1 < 2", ExpressionContext{})
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	var cerr *core.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("expected *core.Error, got %T", err)
	}
}

func TestCELInternal_Eval_CompileError(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Eval(context.Background(), "wat ==", ExpressionContext{})
	if err == nil {
		t.Fatal("expected compile error from Eval, got nil")
	}
}

func TestCELInternal_RegexMatch_PatternTooLong(t *testing.T) {
	env := newTestEnv(t)
	long := strings.Repeat("a", 257)
	expr := "regex.match('" + long + "', 'ignored')"
	_, err := env.Eval(context.Background(), expr, ExpressionContext{})
	if err == nil {
		t.Fatal("expected pattern-too-long error, got nil")
	}
	if !strings.Contains(err.Error(), "256") {
		t.Fatalf("expected error to mention cap 256, got %v", err)
	}
}

func TestCELInternal_RegexMatch_BadPattern(t *testing.T) {
	env := newTestEnv(t)
	_, err := env.Eval(context.Background(), "regex.match('[', 'x')", ExpressionContext{})
	if err == nil {
		t.Fatal("expected regex compile error, got nil")
	}
}

func TestCELInternal_TenantRegion_NilResolver(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.Eval(context.Background(), "tenant.region('acme') == ''", ExpressionContext{})
	if err == nil {
		t.Fatal("expected nil-resolver error, got nil")
	}
	if !strings.Contains(err.Error(), "no resolver") {
		t.Fatalf("expected error to mention no resolver, got %v", err)
	}
}

func TestCELInternal_PolicyTag_NilCatalog(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.Eval(context.Background(), "policy.tag('pii') == ''", ExpressionContext{})
	if err == nil {
		t.Fatal("expected nil-catalog error, got nil")
	}
	if !strings.Contains(err.Error(), "no catalog") {
		t.Fatalf("expected error to mention no catalog, got %v", err)
	}
}

func TestCELInternal_OpAttributes(t *testing.T) {
	env := newTestEnv(t)
	ec := ExpressionContext{
		Op: Operation{
			Verb:       VerbWrite,
			Source:     "pg",
			Schema:     "ledger",
			Table:      "tx",
			Columns:    []string{"id", "amount"},
			Filters:    map[string]string{"tenant": "acme"},
			Limit:      50,
			EstBytes:   1024,
			EstCredits: 0.5,
		},
	}
	mustEval(t, env, "op.source == 'pg' && op.table == 'tx'", ec, true)
	mustEval(t, env, "size(op.columns) == 2", ec, true)
	mustEval(t, env, "op.filters['tenant'] == 'acme'", ec, true)
	mustEval(t, env, "op.limit == 50", ec, true)
	mustEval(t, env, "op.est_bytes == 1024", ec, true)
}

func TestCELInternal_NowDefaultsToWallClock(t *testing.T) {
	env := newTestEnv(t)
	mustEval(t, env, "now > timestamp('2020-01-01T00:00:00Z')", ExpressionContext{}, true)
}

func TestCEL_Compile_Cache_NoDuplicate_UnderConcurrency(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	if err != nil {
		t.Fatal(err)
	}
	const n = 32
	var wg sync.WaitGroup
	progs := make([]cel.Program, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			progs[i], errs[i] = env.Compile("1 < 2")
		}(i)
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("compile %d: %v", i, e)
		}
	}
	for i := 1; i < n; i++ {
		if progs[i] != progs[0] {
			t.Fatalf("goroutine %d got a different cel.Program; cache de-duplication broken", i)
		}
	}
}

func TestCEL_RegexMatch_PatternCached(t *testing.T) {
	env, err := NewCELEnvironment(WithCELTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	const expr = "regex.match('ledger_.*', 'ledger_2026')"
	if _, err := env.Compile(expr); err != nil {
		t.Fatal(err)
	}
	if _, err := env.Eval(context.Background(), expr, ExpressionContext{}); err != nil {
		t.Fatalf("warm eval: %v", err)
	}
	start := time.Now()
	for i := 0; i < 1000; i++ {
		ok, err := env.Eval(context.Background(), expr, ExpressionContext{})
		if err != nil || !ok {
			t.Fatalf("iter %d: ok=%v err=%v", i, ok, err)
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("1000 regex.match calls took %v; pattern cache likely missing", elapsed)
	}
}

func TestChannelLabel_MirrorsAgent(t *testing.T) {
	if got := channelLabel(""); got != "sdk" {
		t.Fatalf("channelLabel(\"\") = %q, want sdk", got)
	}
	if got := channelLabel("mcp"); got != "mcp" {
		t.Fatalf("channelLabel(\"mcp\") = %q, want mcp", got)
	}
}

func TestCallerMap_Channel(t *testing.T) {
	if got := callerToMap(Caller{})["channel"]; got != "sdk" {
		t.Fatalf("empty channel = %v, want sdk", got)
	}
	if got := callerToMap(Caller{Channel: "mcp"})["channel"]; got != "mcp" {
		t.Fatalf("got %v", got)
	}
}
