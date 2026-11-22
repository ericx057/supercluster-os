package base_test

import (
	"context"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestSlowTimer_EmitsWarningWhenExceeded(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t, base.WithSlowThreshold(10*time.Millisecond))
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		time.Sleep(30 * time.Millisecond)
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}

	found := false
	for _, l := range obs.snapshotLogs() {
		if l.msg == "slow_query" && l.level == base.LogLevelWarn {
			found = true
			if l.attrs["operation"] != "select" {
				t.Errorf("slow log operation = %q, want select", l.attrs["operation"])
			}
			if l.attrs["target"] != "tbl" {
				t.Errorf("slow log target = %q, want tbl", l.attrs["target"])
			}
			if _, ok := l.attrs["duration_ms"]; !ok {
				t.Errorf("slow log missing duration_ms attr")
			}
		}
	}
	if !found {
		t.Errorf("no slow_query warning emitted; logs=%v", obs.snapshotLogs())
	}
}

func TestSlowTimer_NoWarningWhenFast(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t, base.WithSlowThreshold(time.Second))
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}
	for _, l := range obs.snapshotLogs() {
		if l.msg == "slow_query" {
			t.Errorf("slow_query emitted on fast call: %+v", l)
		}
	}
}

func TestSlowTimer_DisabledWhenZero(t *testing.T) {
	t.Parallel()
	a, obs, _ := newTestAdapter(t, base.WithSlowThreshold(0))
	q := core.Query{Source: "src", Operation: core.OperationSelect, Target: "tbl"}
	_, err := a.WrapQuery(context.Background(), q, func(ctx context.Context) (core.Result, error) {
		time.Sleep(5 * time.Millisecond)
		return core.Result{}, nil
	})
	if err != nil {
		t.Fatalf("WrapQuery: %v", err)
	}
	for _, l := range obs.snapshotLogs() {
		if l.msg == "slow_query" {
			t.Errorf("slow_query emitted with disabled threshold")
		}
	}
}
