package policy

import (
	"testing"
	"time"
)

func TestVerbAggregate_ValidAndParsed(t *testing.T) {
	if !VerbAggregate.Valid() {
		t.Fatal("aggregate must be a valid verb")
	}
	p, err := Parse([]byte("schema_version: 1\nagents:\n  r:\n    sources:\n      hr:\n        operations:\n          - verb: aggregate\n            tables: [employees]\n"))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := p.Agents["r"].Sources["hr"].Operations[0].Verb; got != VerbAggregate {
		t.Fatalf("verb = %q", got)
	}
}

func TestRuleMatches_ReadDoesNotImplyAggregate(t *testing.T) {
	p, _ := Parse([]byte("schema_version: 1\nagents:\n  r:\n    sources:\n      hr:\n        operations:\n          - verb: read\n            tables: [employees]\n"))
	if _, allow := MatchRules(p, "r", Operation{Verb: VerbAggregate, Source: "hr", Table: "employees"}); len(allow) != 0 {
		t.Fatal("a read rule must not match an aggregate operation")
	}
}

func TestColumnScope_AppliesToAggregate(t *testing.T) {
	res := ResolvedAllow{ColumnIncludeScoped: true, ColumnInclude: []string{"dept"}}
	got := applyColumnScope(res, Operation{Verb: VerbAggregate, Columns: []string{"dept", "salary"}})
	if !containsFold(got.ColumnExclude, "salary") {
		t.Fatalf("salary outside include must be excluded for aggregate: %v", got.ColumnExclude)
	}
	if !columnScopeRefused(res, Operation{Verb: VerbAggregate}) {
		t.Fatal("an include-scoped aggregate with no projection must be refused")
	}
}

func TestRateLimit_AggregateUsesReadsBucket(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	l := NewRateLimiter(WithRateLimiterClock(clk))
	res := ResolvedAllow{RateLimits: &RateLimits{ReadsPerMin: 1}}
	if ok, _ := l.Reserve("acme", "r", Operation{Verb: VerbAggregate}, res); !ok {
		t.Fatal("first aggregate must pass")
	}
	if ok, _ := l.Reserve("acme", "r", Operation{Verb: VerbRead}, res); ok {
		t.Fatal("aggregate and read must share the reads bucket")
	}
}

func TestCEL_OpGroupByAndMetrics(t *testing.T) {
	env := newTestEnv(t)
	agg := &Aggregation{GroupBy: []string{"dept"}, Funcs: []string{"max(salary)"}, MinGroupEstimate: -1}
	ec := ExpressionContext{Op: Operation{Verb: VerbAggregate, Aggregate: agg}}
	mustEval(t, env, `"dept" in op.group_by`, ec, true)
	mustEval(t, env, `op.metrics.exists(m, m.startsWith("max("))`, ec, true)
	mustEval(t, env, `size(op.metrics) == 0`, ExpressionContext{Op: Operation{Verb: VerbRead}}, true)
}
