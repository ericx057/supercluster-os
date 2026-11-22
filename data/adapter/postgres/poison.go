package postgres

import (
	"context"
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func pgPoisonClassify(err error) (poisoned bool, connID string, ok bool) {
	var pg pgError
	if !errors.As(err, &pg) {
		return false, "", false
	}

	state := pg.SQLState()
	class, ok := sqlStateClass(state)
	if !ok {
		return false, "", true
	}

	switch {
	case class == sqlClassConnectionException:
		return true, "", true
	case isServerShutdownState(state):
		return true, "", true
	case state == sqlStateInFailedTxn:
		return true, "", true
	case class == sqlClassInvalidTxnState:
		return true, "", true
	case class == sqlClassInvalidAuth:
		return true, "", true
	}

	return false, "", true
}

func pgErrorClass(state string) base.ErrorClass {
	class, ok := sqlStateClass(state)
	if !ok {
		return base.ErrorClassUnspecified
	}
	switch {
	case class == sqlClassConnectionException, isServerShutdownState(state):
		return base.ErrorClassConnection
	case class == sqlClassInvalidAuth:
		return base.ErrorClassPermission
	case class == sqlClassInvalidTxnState, state == sqlStateInFailedTxn:
		return base.ErrorClassProtocol
	}
	return base.ErrorClassTransient
}

type pgEvictor struct {
	drv    Driver
	pidMap *pidMapAccessor
}

type pidMapAccessor struct {
	a *PostgresAdapter
}

func (m *pidMapAccessor) load(connID string) (uint32, bool) {
	v, ok := m.a.pidByConnID.Load(connID)
	if !ok {
		return 0, false
	}
	pid, ok := v.(uint32)
	return pid, ok
}

func (m *pidMapAccessor) delete(connID string) {
	m.a.pidByConnID.Delete(connID)
}

func (e *pgEvictor) Evict(connID string) {
	pid, ok := e.pidMap.load(connID)
	if !ok {
		return
	}

	_ = e.drv.Cancel(context.Background(), pid)

	e.pidMap.delete(connID)
}

var _ base.Evictor = (*pgEvictor)(nil)

func RegisterPoisonHooks(a *PostgresAdapter) {
	a.poisonEvictor = &pgEvictor{
		drv:    a.drv,
		pidMap: &pidMapAccessor{a: a},
	}
}

func (a *PostgresAdapter) recordPoisonError(connID string, err error) {
	if a.poisonEvictor == nil {
		return
	}
	poisoned, _, ok := pgPoisonClassify(err)
	if !ok || !poisoned {
		return
	}

	var pg pgError
	if !errors.As(err, &pg) {
		return
	}
	class := pgErrorClass(pg.SQLState())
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
