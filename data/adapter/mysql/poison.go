package mysql

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func myPoisonClassify(err error) (poisoned bool, ok bool) {
	var me mysqlError
	if !errors.As(err, &me) {
		return false, false
	}
	switch me.MyErrorNumber() {
	case myErrClientConnectFailed, myErrClientServerGone, myErrClientServerLostQuery:
		return true, true
	case myErrAccessDenied:
		return true, true
	case myErrOptionPreventsStmt:
		return true, true
	case myErrQueryInterrupted:
		// A watchdog KILL QUERY is expected; poisoning on it would cascade evictions across the pool.
		return false, true
	}
	return false, true
}

func myErrorClass(num uint16) base.ErrorClass {
	switch num {
	case myErrClientConnectFailed, myErrClientServerGone, myErrClientServerLostQuery:
		return base.ErrorClassConnection
	case myErrAccessDenied:
		return base.ErrorClassPermission
	case myErrOptionPreventsStmt:
		return base.ErrorClassProtocol
	}
	return base.ErrorClassUnspecified
}

type myEvictor struct {
	poolGet func() Pool
	lookup  func(checkoutID string) (uint64, bool)
	delete  func(checkoutID string)
}

func (e *myEvictor) Evict(checkoutID string) {
	serverID, ok := e.lookup(checkoutID)
	if !ok {
		return
	}
	pool := e.poolGet()
	if pool == nil {
		return
	}
	side, err := pool.Acquire(context.Background())
	if err != nil {
		return
	}
	defer func() { _ = side.Close() }()
	// Bound, never interpolated, even though the id is numeric.
	_, _ = side.ExecContext(context.Background(), "KILL QUERY ?", serverID)
	e.delete(checkoutID)
}

var _ base.Evictor = (*myEvictor)(nil)

func RegisterPoisonHooks(a *MySQLAdapter) {
	a.poisonEvictor = &myEvictor{
		poolGet: func() Pool {
			a.poolMu.RLock()
			defer a.poolMu.RUnlock()
			return a.pool
		},
		lookup: func(checkoutID string) (uint64, bool) {
			return a.lookupServerConnID(checkoutID)
		},
		delete: func(checkoutID string) {
			a.connIDMap.Delete(checkoutID)
		},
	}
}

func (a *MySQLAdapter) recordMyPoisonError(connID string, err error) {
	if a.poisonEvictor == nil {
		return
	}
	poisoned, ok := myPoisonClassify(err)
	if !ok || !poisoned {
		return
	}

	var me mysqlError
	if !errors.As(err, &me) {
		return
	}
	class := myErrorClass(me.MyErrorNumber())
	if class == base.ErrorClassUnspecified || class == base.ErrorClassTransient {
		return
	}

	detector := a.Poison()
	detector.Record(connID, class)
	// The detector's own evictor is a no-op; the live one lives on the adapter.
	if detector.IsPoisoned(connID) {
		a.poisonEvictor.Evict(connID)
	}
}
