package mysql

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestMySQL_PoisonClassify_NetworkErrorsArePoisoned(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		num  uint16
	}{
		{"CR_CONNECTION_ERROR_2002", 2002},
		{"CR_SERVER_GONE_ERROR_2006", 2006},
		{"CR_SERVER_LOST_2013", 2013},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			poisoned, ok := myPoisonClassify(&fakeMyError{num: tc.num})
			if !ok {
				t.Fatalf("ok = false, want true (mysqlError recognised)")
			}
			if !poisoned {
				t.Errorf("poisoned = false, want true for native num %d", tc.num)
			}
		})
	}
}

func TestMySQL_PoisonClassify_AuthExpiredIsPoisoned(t *testing.T) {
	t.Parallel()
	poisoned, ok := myPoisonClassify(&fakeMyError{num: 1045})
	if !ok || !poisoned {
		t.Errorf("ER_ACCESS_DENIED_ERROR (1045): poisoned=%v ok=%v, want both true", poisoned, ok)
	}
}

func TestMySQL_PoisonClassify_QueryInterruptedIsNotPoisoned(t *testing.T) {
	t.Parallel()
	poisoned, ok := myPoisonClassify(&fakeMyError{num: 1317})
	if !ok {
		t.Fatalf("ok = false, want true (mysqlError recognised)")
	}
	if poisoned {
		t.Error("ER_QUERY_INTERRUPTED (1317): poisoned=true, want false (cancellation is expected)")
	}
}

func TestMySQL_PoisonClassify_NonMysqlErrorIsSkipped(t *testing.T) {
	t.Parallel()
	_, ok := myPoisonClassify(errors.New("plain error"))
	if ok {
		t.Error("ok = true on non-mysql error, want false (skip)")
	}
}

func TestMySQL_ErrorClass_NetworkErrorsAreConnection(t *testing.T) {
	t.Parallel()
	for _, num := range []uint16{2002, 2006, 2013} {
		num := num
		got := myErrorClass(num)
		if got != base.ErrorClassConnection {
			t.Errorf("myErrorClass(%d) = %v, want ErrorClassConnection", num, got)
		}
	}
}

func TestMySQL_ErrorClass_AuthErrorsArePermission(t *testing.T) {
	t.Parallel()
	got := myErrorClass(1045)
	if got != base.ErrorClassPermission {
		t.Errorf("myErrorClass(1045) = %v, want ErrorClassPermission", got)
	}
}

func TestMySQL_Evictor_RunsKillQueryOnSideConnection(t *testing.T) {
	t.Parallel()

	const checkoutID = "my-conn-7"
	const serverID uint64 = 4242

	sideConn := &recordingConn{id: 999}
	pool := &recordingPool{conns: []*recordingConn{sideConn}}

	deleted := false
	ev := &myEvictor{
		poolGet: func() Pool { return pool },
		lookup: func(id string) (uint64, bool) {
			if id == checkoutID {
				return serverID, true
			}
			return 0, false
		},
		delete: func(id string) {
			if id == checkoutID {
				deleted = true
			}
		},
	}

	ev.Evict(checkoutID)

	if got := pool.acquireCalls(); got != 1 {
		t.Errorf("pool.Acquire calls = %d, want 1 (KILL QUERY on side conn)", got)
	}
	queries := sideConn.recordedQueries()
	if len(queries) != 1 || queries[0] != "KILL QUERY ?" {
		t.Errorf("ExecContext SQL = %v, want [\"KILL QUERY ?\"]", queries)
	}
	args := sideConn.recordedArgs()
	if len(args) != 1 || len(args[0]) != 1 {
		t.Fatalf("ExecContext args shape unexpected: %v", args)
	}
	gotID, ok := args[0][0].(uint64)
	if !ok || gotID != serverID {
		t.Errorf("KILL QUERY arg = %v, want %d", args[0][0], serverID)
	}
	if !deleted {
		t.Error("connIDMap delete not invoked after Evict")
	}
}

func TestMySQL_Evictor_NoOpsOnUnknownConnID(t *testing.T) {
	t.Parallel()
	pool := &recordingPool{}
	ev := &myEvictor{
		poolGet: func() Pool { return pool },
		lookup:  func(_ string) (uint64, bool) { return 0, false },
		delete:  func(_ string) {},
	}
	ev.Evict("missing-id")
	if got := pool.acquireCalls(); got != 0 {
		t.Errorf("Acquire called %d times for unknown id, want 0", got)
	}
}

func TestMySQL_Evictor_NoOpsWhenPoolNil(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Evict panicked when pool is nil: %v", r)
		}
	}()
	ev := &myEvictor{
		poolGet: func() Pool { return nil },
		lookup:  func(_ string) (uint64, bool) { return 7, true },
		delete:  func(_ string) {},
	}
	ev.Evict("any-id")
}

func TestMySQL_Evictor_DeletesConnIDMapEntryOnEvict(t *testing.T) {
	t.Parallel()
	const checkoutID = "my-conn-X"
	pool := &recordingPool{}
	deleted := false
	ev := &myEvictor{
		poolGet: func() Pool { return pool },
		lookup:  func(_ string) (uint64, bool) { return 9, true },
		delete: func(id string) {
			if id == checkoutID {
				deleted = true
			}
		},
	}
	ev.Evict(checkoutID)
	if !deleted {
		t.Error("delete callback not invoked; connIDMap entry would leak")
	}
}

func TestMySQL_RegisterPoisonHooks_InstallsEvictor(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if a.poisonEvictor != nil {
		t.Fatal("pre-condition: poisonEvictor should be nil before RegisterPoisonHooks")
	}
	RegisterPoisonHooks(a)
	if a.poisonEvictor == nil {
		t.Error("RegisterPoisonHooks did not install evictor")
	}
}

func TestMySQL_RegisterPoisonHooks_IsIdempotent(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Double RegisterPoisonHooks panicked: %v", r)
		}
	}()
	a, _ := makeAdapter(t)
	RegisterPoisonHooks(a)
	first := a.poisonEvictor
	RegisterPoisonHooks(a)
	if a.poisonEvictor == nil {
		t.Error("evictor nil after second RegisterPoisonHooks")
	}
	if a.poisonEvictor == first {
		t.Log("note: second call returned same evictor pointer (acceptable; brief permits replace OR same)")
	}
}

func TestMySQL_RecordPoisonError_NoopBeforeRegisterHooks(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("recordMyPoisonError panicked before RegisterPoisonHooks: %v", r)
		}
	}()
	a, _ := makeAdapter(t)
	a.recordMyPoisonError("my-conn-1", &fakeMyError{num: 2006})
}

func TestMySQL_RecordPoisonError_RecordsAndEvictsAtThreshold(t *testing.T) {
	t.Parallel()
	const checkoutID = "my-conn-trip"
	const serverID uint64 = 5151

	b := makeBaseAdapter(t)
	pool := &recordingPool{conns: []*recordingConn{{id: 100}}}
	drv := &recordingDriver{pool: pool}
	a, err := NewMySQLAdapter(b, drv, MyConfig{
		Host: "localhost", Port: 3306, Database: "testdb",
	})
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}

	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "mysql",
		Options:   map[string]string{"host": "localhost", "port": "3306", "database": "testdb"},
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	mc := conn.(*myConnection)

	a.connIDMap.Store(checkoutID, serverID)

	RegisterPoisonHooks(a)

	for i := 0; i < 3; i++ {
		a.recordMyPoisonError(checkoutID, &fakeMyError{num: 2006})
	}

	if !a.Poison().IsPoisoned(checkoutID) {
		t.Fatal("IsPoisoned = false after 3 connection-class errors; expected true")
	}

	if _, ok := a.lookupServerConnID(checkoutID); ok {
		t.Error("connIDMap still has entry after Evict; delete callback missed")
	}

	if got := pool.acquireCalls(); got < 2 {
		t.Errorf("pool.Acquire calls = %d, want >= 2 (1 Connect + 1 side KILL)", got)
	}

	_ = mc.id
}
