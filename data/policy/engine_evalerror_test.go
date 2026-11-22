package policy

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func evalErrPolicy(field string) string {
	return `
schema_version: 1
agents:
  finance_agent:
    sources:
      bigquery_prod:
        operations:
          - verb: read
            tables: [accounts]
            ` + field + `:
              - op.table == "zz-secret-literal" || int(op.table) == 1
`
}

func TestEngine_CELEvalError_DeniesAsPolicyEvalError(t *testing.T) {
	for _, field := range []string{"constraints", "approval_required"} {
		t.Run(field, func(t *testing.T) {
			var buf bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
			t.Cleanup(func() { slog.SetDefault(prev) })
			eng := approvalGateEngine(t, evalErrPolicy(field), true, &stubApproval{id: "a"})
			d, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller())
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if d.Outcome != OutcomeDeny || d.Reason != ReasonPolicyEvalError {
				t.Fatalf("got %v/%q, want Deny/POLICY_EVAL_ERROR", d.Outcome, d.Reason)
			}
			logged := buf.String()
			for _, leak := range []string{"zz-secret-literal", "int(op.table)", "op.table =="} {
				if strings.Contains(logged, leak) {
					t.Fatalf("log leaks policy source %q: %s", leak, logged)
				}
			}
			for _, want := range []string{`"expr_index":0`, `"category":"cel_eval_error"`, `"rules":`} {
				if !strings.Contains(logged, want) {
					t.Fatalf("log missing %s: %s", want, logged)
				}
			}
		})
	}
}

func TestEngine_BridgeError_AuditsApprovalUnavailable(t *testing.T) {
	sink := &captureSink{}
	pol := mustParse(t, approvalPolicyYAML).AssignRuleIDs()
	bundle := NewBundleFromPolicy("acme", pol, []byte(approvalPolicyYAML), "v1")
	env, _ := NewCELEnvironment(WithCELTimeout(testCELTimeout))
	eng, err := NewEngine(bundle, WithCELEnv(env),
		WithApprovalBridge(&stubApproval{lastErr: errors.New("queue down")}), WithAuditSink(sink))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Evaluate(context.Background(), defaultOp(), defaultCaller()); err == nil {
		t.Fatal("want error")
	}
	evs := sink.snapshot()
	if len(evs) != 1 || evs[0].Reason != ReasonApprovalUnavailable {
		t.Fatalf("audited %+v, want one APPROVAL_UNAVAILABLE event", evs)
	}
}
