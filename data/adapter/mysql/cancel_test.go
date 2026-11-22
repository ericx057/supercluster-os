package mysql

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

type killAcquireErrPool struct {
	recordingPool
	acquireCount atomic.Int32
	err          error
}

func (p *killAcquireErrPool) Acquire(_ context.Context) (Conn, error) {
	p.acquireCount.Add(1)
	return nil, p.err
}

type killExecErrConn struct {
	recordingConn
	execErr error
}

func (c *killExecErrConn) ExecContext(_ context.Context, q string, args ...any) (int64, error) {
	c.mu.Lock()
	c.execQueries = append(c.execQueries, q)
	c.execArgs = append(c.execArgs, args)
	c.mu.Unlock()
	return 0, c.execErr
}

func TestMySQL_NewMyKillFunc_NoOpsOnUnknownConnID(t *testing.T) {
	t.Parallel()
	pool := &recordingPool{}
	poolGet := func() Pool { return pool }
	lookup := func(_ string) (uint64, bool) { return 0, false }

	kf := NewMyKillFunc(poolGet, lookup)
	kf(context.Background(), "unknown-id")

	if got := pool.acquireCalls(); got != 0 {
		t.Errorf("Acquire called %d times on unknown id, want 0", got)
	}
}

func TestMySQL_NewMyKillFunc_NoOpsWhenPoolGetReturnsNil(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("KillFunc panicked when poolGet returned nil: %v", r)
		}
	}()
	poolGet := func() Pool { return nil }
	lookup := func(_ string) (uint64, bool) { return 42, true }

	kf := NewMyKillFunc(poolGet, lookup)
	kf(context.Background(), "any-id")
}

func TestMySQL_NewMyKillFunc_ExecsKillQueryWithServerIDViaPlaceholder(t *testing.T) {
	t.Parallel()
	const serverID uint64 = 12345
	sideConn := &recordingConn{id: 999}
	pool := &recordingPool{conns: []*recordingConn{sideConn}}
	poolGet := func() Pool { return pool }
	lookup := func(id string) (uint64, bool) {
		if id == "checkout-A" {
			return serverID, true
		}
		return 0, false
	}

	kf := NewMyKillFunc(poolGet, lookup)
	kf(context.Background(), "checkout-A")

	queries := sideConn.recordedQueries()
	if len(queries) != 1 {
		t.Fatalf("ExecContext call count = %d, want 1", len(queries))
	}
	if queries[0] != "KILL QUERY ?" {
		t.Errorf("ExecContext SQL = %q, want %q (placeholder discipline)", queries[0], "KILL QUERY ?")
	}
	args := sideConn.recordedArgs()
	if len(args) != 1 || len(args[0]) != 1 {
		t.Fatalf("ExecContext args shape unexpected: %v", args)
	}
	got, ok := args[0][0].(uint64)
	if !ok {
		t.Fatalf("KILL QUERY arg type = %T, want uint64", args[0][0])
	}
	if got != serverID {
		t.Errorf("KILL QUERY arg = %d, want %d", got, serverID)
	}
}

func TestMySQL_NewMyKillFunc_UsesFreshSideConnection(t *testing.T) {
	t.Parallel()
	sideConn := &recordingConn{id: 999}
	pool := &recordingPool{conns: []*recordingConn{sideConn}}
	poolGet := func() Pool { return pool }
	lookup := func(_ string) (uint64, bool) { return 7, true }

	kf := NewMyKillFunc(poolGet, lookup)
	kf(context.Background(), "checkout-A")

	if got := pool.acquireCalls(); got != 1 {
		t.Errorf("pool.Acquire calls = %d, want 1 (KILL QUERY must run on a side conn)", got)
	}

	sideConn.mu.Lock()
	closed := sideConn.closed
	sideConn.mu.Unlock()
	if !closed {
		t.Error("side conn was not closed after KillFunc; pool slot leak")
	}
}

func TestMySQL_NewMyKillFunc_SwallowsExecErrors(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("KillFunc panicked on Exec error: %v", r)
		}
	}()
	conn := &killExecErrConn{
		recordingConn: recordingConn{id: 1},
		execErr:       errors.New("exec exploded"),
	}

	pool := &execErrPool{conn: conn}
	poolGet := func() Pool { return pool }
	lookup := func(_ string) (uint64, bool) { return 7, true }

	kf := NewMyKillFunc(poolGet, lookup)
	kf(context.Background(), "checkout-A")
}

type execErrPool struct {
	recordingPool
	conn *killExecErrConn
}

func (p *execErrPool) Acquire(_ context.Context) (Conn, error) {
	p.mu.Lock()
	p.acquireCount++
	p.mu.Unlock()
	return p.conn, nil
}

func TestMySQL_NewMyKillFunc_SwallowsAcquireErrors(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("KillFunc panicked on Acquire error: %v", r)
		}
	}()
	pool := &killAcquireErrPool{err: errors.New("pool drained")}
	poolGet := func() Pool { return pool }
	lookup := func(_ string) (uint64, bool) { return 7, true }

	kf := NewMyKillFunc(poolGet, lookup)
	kf(context.Background(), "checkout-A")

	if got := pool.acquireCount.Load(); got != 1 {
		t.Errorf("Acquire calls = %d, want 1 (KillFunc should attempt once then bail)", got)
	}
}
