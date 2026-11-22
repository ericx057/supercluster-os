package policy

import (
	"context"
	"testing"
	"time"
)

func TestDecideResolvedRecordsTheRequestItDecided(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := &resolutionRecordingConsole{}
	auditSink := &approvalTimeoutSink{}
	b := NewApprovalBridge(svc, clk, WithApprovalAuditSink(auditSink))

	caller := Caller{Role: "clinical-analyst", TenantID: "meridian-health", AgentID: "chart-review-bot"}
	op := Operation{
		Verb:    VerbRead,
		Source:  "clinical-dw",
		Table:   "encounters",
		Columns: []string{"diagnosis_code", "region"},
		Filters: map[string]string{"region": "northeast"},
	}
	id, _, err := b.RequestApproval(context.Background(), op, caller, []string{"true"})
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}

	res := Resolution{Kind: ResolutionGrant, Generalizable: true, Comment: "weekly cohort report"}
	if err := b.DecideResolved(context.Background(), id, "sasha@meridian", res); err != nil {
		t.Fatalf("DecideResolved: %v", err)
	}

	evs := auditSink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("audit got %d events, want 1", len(evs))
	}
	ev := evs[0]
	if ev.ResolutionPath != "human" {
		t.Fatalf("ResolutionPath = %q, want human", ev.ResolutionPath)
	}
	if ev.Caller.AgentID != "sasha@meridian" {
		t.Fatalf("Caller.AgentID = %q, want the deciding operator", ev.Caller.AgentID)
	}
	if ev.Op.Table != "encounters" || len(ev.Op.Columns) != 2 {
		t.Fatalf("Op = %+v; the record does not say which access was authorized", ev.Op)
	}
	if ev.Op.Filters["region"] != "northeast" {
		t.Fatalf("Op.Filters = %v, want the predicate the operator judged", ev.Op.Filters)
	}
	if ev.RequestedBy.AgentID != "chart-review-bot" || ev.RequestedBy.Role != "clinical-analyst" {
		t.Fatalf("RequestedBy = %+v, want the agent whose request this was", ev.RequestedBy)
	}
	if !ev.Generalizable {
		t.Fatal("the record does not show the decision became a standing rule")
	}
}

func TestDecideResolvedRecordsWhichGrantWasMade(t *testing.T) {
	tests := []struct {
		name     string
		res      Resolution
		wantKind string
	}{
		{
			name:     "plain grant",
			res:      Resolution{Kind: ResolutionGrant},
			wantKind: "GRANT",
		},
		{
			name:     "scoped grant keeps the narrowed set",
			res:      Resolution{Kind: ResolutionGrantScoped, ScopedColumns: []string{"region"}},
			wantKind: "GRANT_SCOPED",
		},
		{
			name:     "monitored grant keeps the tag",
			res:      Resolution{Kind: ResolutionGrantMonitored, MonitorTag: "bulk-export"},
			wantKind: "GRANT_MONITORED",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
			auditSink := &approvalTimeoutSink{}
			b := NewApprovalBridge(&resolutionRecordingConsole{}, clk, WithApprovalAuditSink(auditSink))

			if err := b.DecideResolved(context.Background(), "appr-1", "sasha@meridian", tt.res); err != nil {
				t.Fatalf("DecideResolved: %v", err)
			}
			ev := auditSink.snapshot()[0]
			if ev.Outcome != OutcomeAllow {
				t.Fatalf("Outcome = %v, want ALLOW for every grant form", ev.Outcome)
			}
			if ev.ResolutionKind != tt.wantKind {
				t.Fatalf("ResolutionKind = %q, want %q — the record cannot tell the grants apart",
					ev.ResolutionKind, tt.wantKind)
			}
			if len(ev.ScopedColumns) != len(tt.res.ScopedColumns) {
				t.Fatalf("ScopedColumns = %v, want %v — the narrowing was dropped",
					ev.ScopedColumns, tt.res.ScopedColumns)
			}
			if ev.MonitorTag != tt.res.MonitorTag {
				t.Fatalf("MonitorTag = %q, want %q", ev.MonitorTag, tt.res.MonitorTag)
			}
		})
	}
}

func TestDecideResolvedRecordCarriesNoRequestWhenUnknown(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	auditSink := &approvalTimeoutSink{}
	b := NewApprovalBridge(&resolutionRecordingConsole{}, clk, WithApprovalAuditSink(auditSink))

	err := b.DecideResolved(context.Background(), "appr-unknown", "alice@op", Resolution{Kind: ResolutionGrant})
	if err != nil {
		t.Fatalf("DecideResolved: %v", err)
	}
	ev := auditSink.snapshot()[0]
	if ev.Op.Table != "" || ev.RequestedBy.AgentID != "" {
		t.Fatalf("an unknown id reported a request: Op=%+v RequestedBy=%+v", ev.Op, ev.RequestedBy)
	}
}

func TestPendingRequestIsSnapshotted(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	auditSink := &approvalTimeoutSink{}
	b := NewApprovalBridge(&resolutionRecordingConsole{}, clk, WithApprovalAuditSink(auditSink))

	filters := map[string]string{"region": "northeast"}
	cols := []string{"diagnosis_code"}
	op := Operation{Verb: VerbRead, Source: "clinical-dw", Table: "encounters", Columns: cols, Filters: filters}
	id, _, err := b.RequestApproval(context.Background(), op, Caller{TenantID: "t"}, nil)
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}

	filters["region"] = "everywhere"
	cols[0] = "mrn"

	if err := b.DecideResolved(context.Background(), id, "alice@op", Resolution{Kind: ResolutionGrant}); err != nil {
		t.Fatalf("DecideResolved: %v", err)
	}
	ev := auditSink.snapshot()[0]
	if ev.Op.Filters["region"] != "northeast" || ev.Op.Columns[0] != "diagnosis_code" {
		t.Fatalf("the caller rewrote the decided operation after the fact: %+v", ev.Op)
	}
}
