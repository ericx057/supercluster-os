package policy

import (
	"context"
	"testing"
	"time"
)

func TestResolutionValid(t *testing.T) {
	future := time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name    string
		res     Resolution
		wantErr bool
	}{
		{
			name:    "unspecified kind is rejected",
			res:     Resolution{},
			wantErr: true,
		},
		{
			name: "plain grant",
			res:  Resolution{Kind: ResolutionGrant},
		},
		{
			name: "time-boxed grant",
			res:  Resolution{Kind: ResolutionGrant, ExpiresAt: future},
		},
		{
			name: "scoped grant carries columns",
			res:  Resolution{Kind: ResolutionGrantScoped, ScopedColumns: []string{"age"}},
		},
		{
			name:    "scoped grant without columns is rejected",
			res:     Resolution{Kind: ResolutionGrantScoped},
			wantErr: true,
		},
		{
			name:    "columns on a non-scoped kind are rejected",
			res:     Resolution{Kind: ResolutionGrant, ScopedColumns: []string{"age"}},
			wantErr: true,
		},
		{
			name: "monitored grant carries a tag",
			res:  Resolution{Kind: ResolutionGrantMonitored, MonitorTag: "high-volume"},
		},
		{
			name:    "monitored grant without a tag is rejected",
			res:     Resolution{Kind: ResolutionGrantMonitored},
			wantErr: true,
		},
		{
			name:    "monitor tag on a non-monitored kind is rejected",
			res:     Resolution{Kind: ResolutionDeny, MonitorTag: "x"},
			wantErr: true,
		},
		{
			name: "deny carries a redirect suggestion",
			res:  Resolution{Kind: ResolutionDeny, RedirectTable: "analytics.age_buckets"},
		},
		{
			name:    "redirect on a grant is rejected",
			res:     Resolution{Kind: ResolutionGrant, RedirectTable: "analytics.age_buckets"},
			wantErr: true,
		},
		{
			name:    "expiry on a deny is rejected",
			res:     Resolution{Kind: ResolutionDeny, ExpiresAt: future},
			wantErr: true,
		},
		{
			name:    "a kind off the end of the enum is rejected",
			res:     Resolution{Kind: ResolutionKind(99)},
			wantErr: true,
		},
		{
			name:    "a negative kind is rejected",
			res:     Resolution{Kind: ResolutionKind(-1)},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.res.Valid()
			if tt.wantErr && err == nil {
				t.Fatalf("Valid() = nil, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Valid() = %v, want nil", err)
			}
		})
	}
}

func TestResolutionOutcome(t *testing.T) {
	tests := []struct {
		kind ResolutionKind
		want Outcome
	}{
		{ResolutionGrant, OutcomeAllow},
		{ResolutionGrantScoped, OutcomeAllow},
		{ResolutionGrantMonitored, OutcomeAllow},
		{ResolutionDeny, OutcomeDeny},
		{ResolutionUnspecified, OutcomeApprovalRequired},
	}
	for _, tt := range tests {
		t.Run(tt.kind.String(), func(t *testing.T) {
			if got := (Resolution{Kind: tt.kind}).Outcome(); got != tt.want {
				t.Fatalf("Outcome() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestResolutionKindWireNames(t *testing.T) {
	want := map[ResolutionKind]string{
		ResolutionGrant:          "GRANT",
		ResolutionGrantScoped:    "GRANT_SCOPED",
		ResolutionGrantMonitored: "GRANT_MONITORED",
		ResolutionDeny:           "DENY",
	}
	for kind, name := range want {
		if got := kind.String(); got != name {
			t.Errorf("ResolutionKind(%d).String() = %q, want %q", kind, got, name)
		}
		got, ok := ParseResolutionKind(name)
		if !ok || got != kind {
			t.Errorf("ParseResolutionKind(%q) = (%d, %v), want (%d, true)", name, got, ok, kind)
		}
	}
	if len(resolutionKindNames) != len(want) {
		t.Fatalf("resolutionKindNames holds %d entries, want %d: a new kind needs a wire name here and a case in this table", len(resolutionKindNames), len(want))
	}

	for _, name := range []string{"", "UNSPECIFIED", "unspecified", "grant", "Grant", "GRANT ", "ALLOW", "GRANT_TIMEBOXED"} {
		if got, ok := ParseResolutionKind(name); ok {
			t.Errorf("ParseResolutionKind(%q) = (%d, true), want ok=false", name, got)
		} else if got != ResolutionUnspecified {
			t.Errorf("ParseResolutionKind(%q) returned %d alongside ok=false, want the zero value", name, got)
		}
	}

	if got := ResolutionUnspecified.String(); got != "UNSPECIFIED" {
		t.Errorf("ResolutionUnspecified.String() = %q, want UNSPECIFIED", got)
	}
	if got := ResolutionKind(99).String(); got != "UNSPECIFIED" {
		t.Errorf("ResolutionKind(99).String() = %q, want UNSPECIFIED", got)
	}
}

func TestApprovalBridgeDecideResolved(t *testing.T) {
	tests := []struct {
		name     string
		operator string
		res      Resolution
		wantErr  bool
	}{
		{
			name:     "grant is forwarded",
			operator: "op-1",
			res:      Resolution{Kind: ResolutionGrant, Generalizable: true},
		},
		{
			name:     "empty operator is rejected",
			operator: "",
			res:      Resolution{Kind: ResolutionGrant},
			wantErr:  true,
		},
		{
			name:     "invalid payload is rejected before forwarding",
			operator: "op-1",
			res:      Resolution{Kind: ResolutionGrantScoped},
			wantErr:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &resolutionRecordingConsole{}
			b := NewApprovalBridge(svc, wallClock{})
			err := b.DecideResolved(context.Background(), "appr-1", tt.operator, tt.res)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("DecideResolved() = nil, want error")
				}
				if svc.resolvedCalls != 0 {
					t.Fatalf("console saw %d calls, want 0", svc.resolvedCalls)
				}
				return
			}
			if err != nil {
				t.Fatalf("DecideResolved() = %v, want nil", err)
			}
			if svc.resolvedCalls != 1 {
				t.Fatalf("console saw %d calls, want 1", svc.resolvedCalls)
			}
			if svc.lastRes.Kind != tt.res.Kind {
				t.Fatalf("kind = %v, want %v", svc.lastRes.Kind, tt.res.Kind)
			}
		})
	}
}

func TestApprovalBridgeDecideResolved_AuditEvent(t *testing.T) {
	tests := []struct {
		name        string
		res         Resolution
		wantOutcome Outcome
		wantReason  DenyReason
	}{
		{
			name:        "grant emits allow with no reason",
			res:         Resolution{Kind: ResolutionGrant},
			wantOutcome: OutcomeAllow,
			wantReason:  "",
		},
		{
			name:        "deny emits deny with role-deny reason",
			res:         Resolution{Kind: ResolutionDeny},
			wantOutcome: OutcomeDeny,
			wantReason:  ReasonRoleDeny,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
			svc := &resolutionRecordingConsole{}
			auditSink := &approvalTimeoutSink{}
			b := NewApprovalBridge(svc, clk, WithApprovalAuditSink(auditSink))

			if err := b.DecideResolved(context.Background(), "appr-1", "alice@op", tt.res); err != nil {
				t.Fatalf("DecideResolved: %v", err)
			}
			evs := auditSink.snapshot()
			if len(evs) != 1 {
				t.Fatalf("audit got %d events, want 1", len(evs))
			}
			ev := evs[0]
			if ev.Outcome != tt.wantOutcome {
				t.Fatalf("Outcome = %v, want %v", ev.Outcome, tt.wantOutcome)
			}
			if ev.Reason != tt.wantReason {
				t.Fatalf("Reason = %v, want %v", ev.Reason, tt.wantReason)
			}
			if ev.ApprovalID != "appr-1" {
				t.Fatalf("ApprovalID = %q, want appr-1", ev.ApprovalID)
			}
			if ev.Caller.AgentID != "alice@op" {
				t.Fatalf("Caller.AgentID = %q, want alice@op", ev.Caller.AgentID)
			}
		})
	}
}

type resolutionRecordingConsole struct {
	resolvedCalls int
	lastRes       Resolution
}

func (c *resolutionRecordingConsole) Submit(_ context.Context, _ ApprovalSubmission) (string, error) {
	return "appr-1", nil
}
func (c *resolutionRecordingConsole) Decide(_ context.Context, _, _, _, _ string) error { return nil }
func (c *resolutionRecordingConsole) DecideResolved(_ context.Context, _, _ string, res Resolution) error {
	c.resolvedCalls++
	c.lastRes = res
	return nil
}
func (c *resolutionRecordingConsole) SweepExpired(_ context.Context) (int, error) { return 0, nil }
