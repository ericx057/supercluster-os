package policy

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeConsoleService struct {
	mu sync.Mutex

	submissions []consoleSubmission
	decided     []consoleDecision
	expired     []string

	nextID    int
	now       func() time.Time
	submitErr error
}

type consoleSubmission struct {
	id        string
	req       ApprovalSubmission
	expiresAt time.Time
	status    string
}

type consoleDecision struct {
	id       string
	operator string
	decision string
	comment  string
}

func newFakeConsole(now func() time.Time) *fakeConsoleService {
	return &fakeConsoleService{now: now}
}

func (f *fakeConsoleService) Submit(_ context.Context, req ApprovalSubmission) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.submitErr != nil {
		return "", f.submitErr
	}
	f.nextID++
	id := "appr_" + itoaTest(f.nextID)
	f.submissions = append(f.submissions, consoleSubmission{
		id:        id,
		req:       req,
		expiresAt: req.ExpiresAt,
		status:    "pending",
	})
	return id, nil
}

func (f *fakeConsoleService) Decide(_ context.Context, id, operator, decision, comment string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.decided = append(f.decided, consoleDecision{id: id, operator: operator, decision: decision, comment: comment})
	for i, s := range f.submissions {
		if s.id == id {
			f.submissions[i].status = decision
			return nil
		}
	}
	return errors.New("unknown id: " + id)
}

func (f *fakeConsoleService) DecideResolved(_ context.Context, _, _ string, _ Resolution) error {
	return nil
}

func (f *fakeConsoleService) SweepExpired(_ context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rejected := 0
	now := f.now()
	for i, s := range f.submissions {
		if s.status == "pending" && !s.expiresAt.IsZero() && now.After(s.expiresAt) {
			f.submissions[i].status = "rejected"
			f.expired = append(f.expired, s.id)
			rejected++
		}
	}
	return rejected, nil
}

func (f *fakeConsoleService) snapshot() []consoleSubmission {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]consoleSubmission, len(f.submissions))
	copy(out, f.submissions)
	return out
}

func (f *fakeConsoleService) lastSubmissionExpiry() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.submissions) == 0 {
		return time.Time{}
	}
	return f.submissions[len(f.submissions)-1].expiresAt
}

func itoaTest(n int) string {
	if n == 0 {
		return "0"
	}
	digits := []byte{}
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}

type captureWebhook struct {
	mu       sync.Mutex
	calls    [][]byte
	urls     []string
	err      error
	calledAt atomic.Int64
}

func (c *captureWebhook) sink(_ context.Context, url string, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	c.urls = append(c.urls, url)
	c.calls = append(c.calls, append([]byte(nil), payload...))
	c.calledAt.Store(time.Now().UnixNano())
	return nil
}

func (c *captureWebhook) snapshot() ([][]byte, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pl := make([][]byte, len(c.calls))
	copy(pl, c.calls)
	ur := make([]string, len(c.urls))
	copy(ur, c.urls)
	return pl, ur
}

type approvalTimeoutSink struct {
	mu     sync.Mutex
	events []PolicyDecisionEvent
}

func (a *approvalTimeoutSink) OnDecision(_ context.Context, ev PolicyDecisionEvent) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.events = append(a.events, ev)
	return nil
}

func (a *approvalTimeoutSink) snapshot() []PolicyDecisionEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]PolicyDecisionEvent, len(a.events))
	copy(out, a.events)
	return out
}

func TestApprovals_TriggeredWhenConditionMatches(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	b := NewApprovalBridge(svc, clk)

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""})
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	if id == "" {
		t.Fatalf("RequestApproval returned empty id")
	}
	if len(svc.snapshot()) != 1 {
		t.Fatalf("console got %d submissions, want 1", len(svc.snapshot()))
	}
}

func TestApprovals_ReturnsApprovalID(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	b := NewApprovalBridge(svc, clk)

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""})
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	if id == "" {
		t.Fatalf("returned id is empty")
	}
}

func TestApprovals_DefaultExpiry1Hour_AutoReject(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	auditSink := &approvalTimeoutSink{}
	b := NewApprovalBridge(svc, clk, WithApprovalAuditSink(auditSink))

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""})
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	if id == "" {
		t.Fatalf("returned id is empty")
	}
	wantExpiry := clk.Now().Add(DefaultApprovalExpiry)
	if got := svc.lastSubmissionExpiry(); !got.Equal(wantExpiry) {
		t.Fatalf("expiry = %v, want %v", got, wantExpiry)
	}

	clk.Advance(2 * time.Hour)
	rejected, err := b.SweepExpired(context.Background())
	if err != nil {
		t.Fatalf("SweepExpired: %v", err)
	}
	if rejected != 1 {
		t.Fatalf("rejected = %d, want 1", rejected)
	}
	if status := svc.snapshot()[0].status; status != "rejected" {
		t.Fatalf("status = %q, want rejected", status)
	}
	evs := auditSink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("audit got %d events, want 1", len(evs))
	}
	if evs[0].Reason != ReasonApprovalTimeout {
		t.Fatalf("audit reason = %q, want %q", evs[0].Reason, ReasonApprovalTimeout)
	}
	if evs[0].ApprovalID != id {
		t.Fatalf("audit ApprovalID = %q, want %q", evs[0].ApprovalID, id)
	}
}

type resolvedCheckerConsole struct {
	*fakeConsoleService
	mu          sync.Mutex
	resolvedIDs map[string]bool
}

func (c *resolvedCheckerConsole) TakeResolved(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	ok := c.resolvedIDs[id]
	delete(c.resolvedIDs, id)
	return ok
}

func (c *resolvedCheckerConsole) markResolved(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resolvedIDs[id] = true
}

func (c *resolvedCheckerConsole) stillTracks(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.resolvedIDs[id]
	return ok
}

func TestApprovals_SweepExpired_ConsultsResolvedChecker(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := &resolvedCheckerConsole{fakeConsoleService: newFakeConsole(clk.Now), resolvedIDs: map[string]bool{}}
	auditSink := &approvalTimeoutSink{}
	b := NewApprovalBridge(svc, clk, WithApprovalAuditSink(auditSink))

	resolvedID, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err != nil {
		t.Fatalf("RequestApproval (resolved): %v", err)
	}
	abandonedID, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err != nil {
		t.Fatalf("RequestApproval (abandoned): %v", err)
	}
	svc.markResolved(resolvedID)

	clk.Advance(2 * DefaultApprovalExpiry)
	if _, err := b.SweepExpired(context.Background()); err != nil {
		t.Fatalf("SweepExpired: %v", err)
	}

	if svc.stillTracks(resolvedID) {
		t.Fatal("TakeResolved was never asked about the resolved id")
	}
	var sawResolved, sawAbandoned bool
	for _, ev := range auditSink.snapshot() {
		switch ev.ApprovalID {
		case resolvedID:
			sawResolved = true
		case abandonedID:
			sawAbandoned = true
		}
	}
	if sawResolved {
		t.Error("SweepExpired emitted APPROVAL_TIMEOUT for an id ResolvedChecker reported already resolved")
	}
	if !sawAbandoned {
		t.Error("SweepExpired did not emit APPROVAL_TIMEOUT for a genuinely-abandoned id")
	}

	svc2 := &resolvedCheckerConsole{fakeConsoleService: newFakeConsole(clk.Now), resolvedIDs: map[string]bool{}}
	b2 := NewApprovalBridge(svc2, clk)
	id2, _, err := b2.RequestApproval(context.Background(), defaultOp(), defaultCaller(), nil)
	if err != nil {
		t.Fatalf("RequestApproval (no sink): %v", err)
	}
	svc2.markResolved(id2)
	clk.Advance(2 * DefaultApprovalExpiry)
	if _, err := b2.SweepExpired(context.Background()); err != nil {
		t.Fatalf("SweepExpired (no sink): %v", err)
	}
	if svc2.stillTracks(id2) {
		t.Fatal("TakeResolved was never asked when no audit sink was configured")
	}
}

func TestApprovals_RouteViaConsoleService_NotWebhookOnly(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	wh := &captureWebhook{}
	b := NewApprovalBridge(svc, clk, WithWebhookNotification(wh.sink, "https://hooks.example.com/approvals"))

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""})
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	if id == "" {
		t.Fatalf("returned id is empty")
	}
	if len(svc.snapshot()) != 1 {
		t.Fatalf("console submissions = %d, want 1", len(svc.snapshot()))
	}
	payloads, _ := wh.snapshot()
	if len(payloads) != 1 {
		t.Fatalf("webhook calls = %d, want 1", len(payloads))
	}
}

func TestApprovals_Webhook_FiredAsSecondary(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	wh := &captureWebhook{err: errors.New("webhook offline")}
	b := NewApprovalBridge(svc, clk, WithWebhookNotification(wh.sink, "https://hooks.example.com/approvals"))

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""})
	if err != nil {
		t.Fatalf("RequestApproval must succeed even when webhook fails; got %v", err)
	}
	if id == "" {
		t.Fatalf("returned id is empty")
	}
	if len(svc.snapshot()) != 1 {
		t.Fatalf("console submissions = %d, want 1", len(svc.snapshot()))
	}
}

func TestApprovals_ApproverIdentityRecorded(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	svc := newFakeConsole(clk.Now)
	auditSink := &approvalTimeoutSink{}
	b := NewApprovalBridge(svc, clk, WithApprovalAuditSink(auditSink))

	id, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""})
	if err != nil {
		t.Fatalf("RequestApproval: %v", err)
	}
	if err := b.Decide(context.Background(), id, "alice@op", "approved", "looks ok"); err != nil {
		t.Fatalf("Decide: %v", err)
	}
	evs := auditSink.snapshot()
	if len(evs) != 1 {
		t.Fatalf("audit got %d events, want 1 (Decide)", len(evs))
	}
	if evs[0].Caller.AgentID != "alice@op" {
		t.Fatalf("approver identity = %q, want alice@op", evs[0].Caller.AgentID)
	}
	if evs[0].ApprovalID != id {
		t.Fatalf("audit ApprovalID = %q, want %q", evs[0].ApprovalID, id)
	}
}

type dedupingConsole struct{ *fakeConsoleService }

func (d dedupingConsole) Submit(ctx context.Context, req ApprovalSubmission) (string, error) {
	if _, err := d.fakeConsoleService.Submit(ctx, req); err != nil {
		return "", err
	}
	return "case-1", nil
}

func TestApprovals_Webhook_OncePerPendingCase(t *testing.T) {
	clk := NewFakeClock(time.Date(2026, 5, 30, 12, 0, 0, 0, time.UTC))
	wh := &captureWebhook{}
	b := NewApprovalBridge(dedupingConsole{newFakeConsole(clk.Now)}, clk, WithWebhookNotification(wh.sink, "https://hooks.example.com/approvals"))
	for range 3 {
		if _, _, err := b.RequestApproval(context.Background(), defaultOp(), defaultCaller(), []string{"op.verb == \"read\""}); err != nil {
			t.Fatalf("RequestApproval: %v", err)
		}
	}
	if payloads, _ := wh.snapshot(); len(payloads) != 1 {
		t.Fatalf("webhook calls = %d, want 1", len(payloads))
	}
}
