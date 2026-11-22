package base_test

import (
	"context"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

type stubObserver struct {
	mu       sync.Mutex
	ops      []base.OpInfo
	logs     []logEntry
	spans    []spanEntry
	spanEnds int
}

type logEntry struct {
	level base.LogLevel
	msg   string
	attrs map[string]string
}

type spanEntry struct {
	name  string
	attrs map[string]string
}

func (o *stubObserver) RecordOp(_ context.Context, op base.OpInfo) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ops = append(o.ops, op)
}

func (o *stubObserver) StartSpan(ctx context.Context, name string, attrs map[string]string) (context.Context, base.SpanCloser) {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := copyAttrs(attrs)
	o.spans = append(o.spans, spanEntry{name: name, attrs: cp})
	return ctx, base.SpanCloserFunc(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.spanEnds++
	})
}

func (o *stubObserver) Log(_ context.Context, level base.LogLevel, msg string, attrs map[string]string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.logs = append(o.logs, logEntry{level: level, msg: msg, attrs: copyAttrs(attrs)})
}

func (o *stubObserver) snapshotOps() []base.OpInfo {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]base.OpInfo, len(o.ops))
	copy(out, o.ops)
	return out
}

func (o *stubObserver) snapshotLogs() []logEntry {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]logEntry, len(o.logs))
	copy(out, o.logs)
	return out
}

func (o *stubObserver) snapshotSpans() ([]spanEntry, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]spanEntry, len(o.spans))
	copy(out, o.spans)
	return out, o.spanEnds
}

func copyAttrs(attrs map[string]string) map[string]string {
	if attrs == nil {
		return nil
	}
	out := make(map[string]string, len(attrs))
	for k, v := range attrs {
		out[k] = v
	}
	return out
}

type stubSandbox struct {
	mu              sync.Mutex
	budgetExceeded  bool
	saw             int
	lastBudget      base.Budget
	returnErrOnExit error
}

func (s *stubSandbox) Run(ctx context.Context, budget base.Budget, fn func(ctx context.Context) error) error {
	s.mu.Lock()
	s.saw++
	s.lastBudget = budget
	exceeded := s.budgetExceeded
	exitErr := s.returnErrOnExit
	s.mu.Unlock()
	if exceeded {
		return base.ErrBudgetExceeded
	}
	if err := fn(ctx); err != nil {
		return err
	}
	return exitErr
}

func (s *stubSandbox) setBudgetExceeded(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.budgetExceeded = v
}

type drivenError struct{ tag string }

func (d *drivenError) Error() string { return "driven: " + d.tag }
