package mysql

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func makeBaseAdapter(t *testing.T) *base.BaseAdapter {
	t.Helper()
	b, err := base.NewBaseAdapter("mysql",
		base.WithObserver(&adapterTestObserver{}),
		base.WithSandbox(&adapterTestSandbox{}),
	)
	if err != nil {
		t.Fatalf("NewBaseAdapter: %v", err)
	}
	return b
}

func makeAdapter(t *testing.T) (*MySQLAdapter, *recordingDriver) {
	t.Helper()
	b := makeBaseAdapter(t)
	drv := &recordingDriver{}
	cfg := MyConfig{
		Host:     "localhost",
		Port:     3306,
		Database: "testdb",
	}
	a, err := NewMySQLAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}
	if a == nil {
		t.Fatal("NewMySQLAdapter: returned nil adapter")
	}
	return a, drv
}

func TestMySQL_NewMySQLAdapter_RejectsNilBase(t *testing.T) {
	t.Parallel()
	_, err := NewMySQLAdapter(nil, &fakeDriver{}, MyConfig{})
	if err == nil {
		t.Fatal("NewMySQLAdapter(nil base): expected error, got nil")
	}
}

func TestMySQL_NewMySQLAdapter_RejectsNilDriver(t *testing.T) {
	t.Parallel()
	b := makeBaseAdapter(t)
	_, err := NewMySQLAdapter(b, nil, MyConfig{})
	if err == nil {
		t.Fatal("NewMySQLAdapter(nil drv): expected error, got nil")
	}
}

func TestMySQL_NewMySQLAdapter_RegistersErrMapTranslators(t *testing.T) {
	t.Parallel()
	b := makeBaseAdapter(t)
	drv := &fakeDriver{}
	if _, err := NewMySQLAdapter(b, drv, MyConfig{}); err != nil {
		t.Fatalf("NewMySQLAdapter: %v", err)
	}
	got := b.ErrMap().Translate(&fakeMyError{num: 1062})
	if got != core.INVALID_QUERY {
		t.Errorf("ErrMap.Translate(1062) = %v, want INVALID_QUERY", got)
	}
}

func TestMySQL_Adapter_ID(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if a.ID() != core.AdapterID("mysql") {
		t.Errorf("ID() = %q, want %q", a.ID(), "mysql")
	}
}

func TestMySQL_Adapter_Version(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if a.Version() == "" {
		t.Error("Version(): empty string")
	}
}

func TestMySQL_Adapter_Capabilities_ExposesDriverTag(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.DriverTag(); got != "go-sql-driver/mysql" {
		t.Errorf("DriverTag() = %q, want %q", got, "go-sql-driver/mysql")
	}

	caps := a.Capabilities()
	want := Capabilities()
	if caps != want {
		t.Errorf("Capabilities mismatch: got %+v, want %+v", caps, want)
	}
}

func makeConnectCfg() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "mysql",
		Options: map[string]string{
			"host":     "localhost",
			"port":     "3306",
			"database": "testdb",
		},
	}
}

func TestMySQL_Connect_OpensPoolOnFirstCall(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()
	if got := drv.openCallCount(); got != 1 {
		t.Errorf("Open call count = %d, want 1", got)
	}
}

func TestMySQL_Connect_ReusesPoolOnSubsequentCalls(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	c1, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #1: %v", err)
	}
	defer c1.Close()
	c2, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}
	defer c2.Close()
	if got := drv.openCallCount(); got != 1 {
		t.Errorf("Open call count after two Connects = %d, want 1 (pool reused)", got)
	}
}

func TestMySQL_Connect_ReturnsConnectionWithStableID(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	c1, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #1: %v", err)
	}
	defer c1.Close()
	c2, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}
	defer c2.Close()
	if c1.ID() == "" || c2.ID() == "" {
		t.Fatalf("connection IDs must be non-empty: c1=%q c2=%q", c1.ID(), c2.ID())
	}
	if c1.ID() == c2.ID() {
		t.Errorf("connection IDs must be unique across acquires: c1=%q c2=%q", c1.ID(), c2.ID())
	}
}

func TestMySQL_Connect_StoresServerSideConnIDForKillRouting(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)

	const serverID uint64 = 4242
	pool := &recordingPool{conns: []*recordingConn{{id: serverID}}}
	drv.pool = pool

	c, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer c.Close()

	got, ok := a.lookupServerConnID(c.ID())
	if !ok {
		t.Fatalf("lookupServerConnID(%q): not found", c.ID())
	}
	if got != serverID {
		t.Errorf("server-side ConnID for checkout %q = %d, want %d", c.ID(), got, serverID)
	}
}

func TestMySQL_Ping_DelegatesToDriverConn(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	rc := &recordingConn{id: 7}
	drv.pool = &recordingPool{conns: []*recordingConn{rc}}

	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if len(rc.recordedQueries()) == 0 {
		t.Errorf("Ping did not delegate to driverConn (no ExecContext recorded)")
	}
}

func TestMySQL_Ping_RejectsForeignConnectionTypeWithInternalError(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	err := a.Ping(context.Background(), &fakeForeignConn{})
	if err == nil {
		t.Fatal("Ping with foreign conn: expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Ping foreign conn: expected *core.Error, got %T (%v)", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Ping foreign conn: code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

type fakeForeignConn struct{}

func (c *fakeForeignConn) ID() string   { return "foreign" }
func (c *fakeForeignConn) Close() error { return nil }

func TestMySQL_HealthCheck_ReturnsPoolStatsWhenConnected(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	drv.pool = &recordingPool{
		stat: PoolStat{MaxConns: 17, AcquiredConns: 3, IdleConns: 4, TotalConns: 7},
	}
	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if h.ConnPoolMax != 17 {
		t.Errorf("Health.ConnPoolMax = %d, want 17", h.ConnPoolMax)
	}
}

func TestMySQL_HealthCheck_ReturnsSourceUnavailableBeforeConnect(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	h, err := a.HealthCheck(context.Background(), nil)
	if err != nil {
		t.Fatalf("HealthCheck pre-connect: %v", err)
	}
	if h.Status != core.HealthUnhealthy {
		t.Errorf("HealthCheck pre-connect: Status = %v, want HealthUnhealthy", h.Status)
	}
}

func TestMySQL_Shutdown_DrainsPoolAndIsIdempotent(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	drv.pool = &recordingPool{}
	if _, err := a.Connect(context.Background(), makeConnectCfg()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown #1: %v", err)
	}
	if got := drv.pool.closeCallCount(); got != 1 {
		t.Errorf("pool.Close call count after Shutdown #1 = %d, want 1", got)
	}
	if err := a.Shutdown(context.Background()); err != nil {
		t.Errorf("Shutdown #2: expected nil error on second call, got %v", err)
	}
	if got := drv.pool.closeCallCount(); got != 1 {
		t.Errorf("pool.Close call count after Shutdown #2 = %d, want 1 (idempotent)", got)
	}
}

func TestMySQL_Shutdown_ClearsConnIDMap(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	drv.pool = &recordingPool{conns: []*recordingConn{{id: 11}, {id: 22}}}
	c1, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #1: %v", err)
	}
	c2, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}

	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if _, ok := a.lookupServerConnID(c1.ID()); ok {
		t.Errorf("connIDMap[%q] still present after Shutdown", c1.ID())
	}
	if _, ok := a.lookupServerConnID(c2.ID()); ok {
		t.Errorf("connIDMap[%q] still present after Shutdown", c2.ID())
	}
}

func TestMySQL_Connection_Close_Idempotent(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	closes := 0
	rc := &recordingConn{id: 9, closeFn: func() { closes++ }}
	drv.pool = &recordingPool{conns: []*recordingConn{rc}}

	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("Close #1: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Errorf("Close #2: expected nil, got %v", err)
	}
	if closes != 1 {
		t.Errorf("driver Close call count = %d, want 1 (idempotent)", closes)
	}
}

func TestMySQL_Connection_Close_RemovesFromConnIDMap(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	drv.pool = &recordingPool{conns: []*recordingConn{{id: 5}}}
	c, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if _, ok := a.lookupServerConnID(c.ID()); !ok {
		t.Fatalf("connIDMap missing %q before Close", c.ID())
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, ok := a.lookupServerConnID(c.ID()); ok {
		t.Errorf("connIDMap still has %q after Close", c.ID())
	}
}

func TestMySQL_RelDriver_BeginTx_RejectsForeignConnectionType(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	rd := a.RelationalAdapter.Driver()
	_, err := rd.BeginTx(context.Background(), &fakeForeignConn{}, base.TxnOptions{})
	if err == nil {
		t.Fatal("BeginTx with foreign conn: expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("BeginTx foreign conn: expected *core.Error, got %T (%v)", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("BeginTx foreign conn: code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestMySQL_RelDriver_BeginTx_AppliesIsolationAndReadOnly(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	rec := &recordingTx{}
	rc := &recordingConn{id: 1, tx: rec}
	drv.pool = &recordingPool{conns: []*recordingConn{rc}}

	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	rd := a.RelationalAdapter.Driver()
	tx, err := rd.BeginTx(context.Background(), conn, base.TxnOptions{
		Isolation: base.IsoRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if tx == nil {
		t.Fatal("BeginTx: returned nil Tx")
	}

	gotQueries := rec.recordedQueries()
	foundIso, foundRO := false, false
	for _, q := range gotQueries {
		if q == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" {
			foundIso = true
		}
		if q == "SET TRANSACTION READ ONLY" {
			foundRO = true
		}
	}
	if !foundIso {
		t.Errorf("missing SET TRANSACTION ISOLATION LEVEL REPEATABLE READ in %v", gotQueries)
	}
	if !foundRO {
		t.Errorf("missing SET TRANSACTION READ ONLY in %v", gotQueries)
	}
}

func TestMySQL_RelDriver_BeginTx_RollsBackOnSetTransactionFailure(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	wantErr := errors.New("set_transaction_boom")
	rec := &recordingTx{errExec: wantErr}
	rc := &recordingConn{id: 2, tx: rec}
	drv.pool = &recordingPool{conns: []*recordingConn{rc}}

	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	rd := a.RelationalAdapter.Driver()
	_, gotErr := rd.BeginTx(context.Background(), conn, base.TxnOptions{
		Isolation: base.IsoRepeatableRead,
	})
	if gotErr == nil {
		t.Fatal("BeginTx: expected SET TRANSACTION error, got nil")
	}
	if !errors.Is(gotErr, wantErr) {
		t.Errorf("BeginTx error: got %v, want %v", gotErr, wantErr)
	}
	rec.mu.Lock()
	rollbacks := rec.rollbackCnt
	rec.mu.Unlock()
	if rollbacks != 1 {
		t.Errorf("Rollback call count after SET TRANSACTION failure = %d, want 1", rollbacks)
	}
}

func TestMySQL_KillFunc_UsesSideConnectionAndKillQueryStatement(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	const serverID uint64 = 9876
	inflight := &recordingConn{id: serverID}
	side := &recordingConn{id: 99}
	drv.pool = &recordingPool{conns: []*recordingConn{inflight, side}}

	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	if err := a.invokeKillFunc(context.Background(), conn.ID()); err != nil {
		t.Fatalf("invokeKillFunc: %v", err)
	}

	sideQueries := side.recordedQueries()
	sideArgs := side.recordedArgs()
	if len(sideQueries) == 0 {
		t.Fatalf("side conn received no exec; expected KILL QUERY %d", serverID)
	}
	wantSQL := "KILL QUERY ?"
	foundIdx := -1
	for i, q := range sideQueries {
		if q == wantSQL {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		t.Fatalf("side conn queries = %v, want one of them == %q", sideQueries, wantSQL)
	}
	if len(sideArgs[foundIdx]) != 1 || sideArgs[foundIdx][0] != serverID {
		t.Errorf("KILL QUERY args = %v, want [%d]", sideArgs[foundIdx], serverID)
	}

	for _, q := range inflight.recordedQueries() {
		if q == wantSQL {
			t.Errorf("in-flight conn received KILL QUERY: must use side conn")
		}
	}

	if got := drv.pool.acquireCalls(); got < 2 {
		t.Errorf("pool acquire count = %d, want >= 2 (KILL QUERY needs a fresh side conn)", got)
	}
}

func TestMySQL_KillFunc_ReturnsErrorWhenPoolNil(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	err := a.invokeKillFunc(context.Background(), "any-id")
	if err == nil {
		t.Fatal("invokeKillFunc with nil pool: expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("invokeKillFunc nil pool: expected *core.Error, got %T (%v)", err, err)
	}
	if ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("invokeKillFunc nil pool: code = %v, want SOURCE_UNAVAILABLE", ce.Code)
	}
}

func TestMySQL_DefaultIsolation_IsRepeatableRead(t *testing.T) {
	t.Parallel()
	a, _ := makeAdapter(t)
	if got := a.RelationalAdapter.DefaultIsolation(); got != base.IsoRepeatableRead {
		t.Errorf("DefaultIsolation() = %v, want IsoRepeatableRead", got)
	}
}

func TestMySQL_MyTx_DelegatesCommitAndRollback(t *testing.T) {
	t.Parallel()

	a, drv := makeAdapter(t)
	commitTx := &recordingTx{}
	rc := &recordingConn{id: 31, tx: commitTx}
	drv.pool = &recordingPool{conns: []*recordingConn{rc}}
	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	rd := a.RelationalAdapter.Driver()
	tx, err := rd.BeginTx(context.Background(), conn, base.TxnOptions{Isolation: base.IsoRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	commitTx.mu.Lock()
	gotCommit := commitTx.commitCalls
	commitTx.mu.Unlock()
	if gotCommit != 1 {
		t.Errorf("Tx.Commit call count = %d, want 1", gotCommit)
	}

	rollTx := &recordingTx{}
	rcR := &recordingConn{id: 32, tx: rollTx}
	drv.pool = &recordingPool{conns: []*recordingConn{rcR}}

	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	conn2, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}
	defer conn2.Close()
	tx2, err := rd.BeginTx(context.Background(), conn2, base.TxnOptions{Isolation: base.IsoRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTx #2: %v", err)
	}
	if err := tx2.Rollback(context.Background()); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	rollTx.mu.Lock()
	gotRoll := rollTx.rollbackCnt
	rollTx.mu.Unlock()
	if gotRoll != 1 {
		t.Errorf("Tx.Rollback call count = %d, want 1", gotRoll)
	}
}

func TestMySQL_AdapterClose_DelegatesToConnection(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	closes := 0
	rc := &recordingConn{id: 41, closeFn: func() { closes++ }}
	drv.pool = &recordingPool{conns: []*recordingConn{rc}}

	if err := a.Close(nil); err != nil {
		t.Errorf("Close(nil): expected nil, got %v", err)
	}
	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close(conn): %v", err)
	}
	if closes != 1 {
		t.Errorf("driver Close count after Close(conn) = %d, want 1", closes)
	}
}

func TestMySQL_RelDriver_BeginTx_AppliesEveryIsolationLevel(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   base.IsolationLevel
		want string
	}{
		{base.IsoReadUncommitted, "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"},
		{base.IsoReadCommitted, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"},
		{base.IsoRepeatableRead, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"},
		{base.IsoSerializable, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"},

		{base.IsoDefault, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.in.String(), func(t *testing.T) {
			t.Parallel()
			a, drv := makeAdapter(t)
			rec := &recordingTx{}
			rc := &recordingConn{id: 51, tx: rec}
			drv.pool = &recordingPool{conns: []*recordingConn{rc}}
			conn, err := a.Connect(context.Background(), makeConnectCfg())
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			defer conn.Close()
			rd := a.RelationalAdapter.Driver()
			if _, err := rd.BeginTx(context.Background(), conn, base.TxnOptions{Isolation: tc.in}); err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			found := false
			for _, q := range rec.recordedQueries() {
				if q == tc.want {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("missing %q in recorded queries %v", tc.want, rec.recordedQueries())
			}
		})
	}
}

func TestMySQL_Connection_Close_DropsPrepStmtCacheEntries(t *testing.T) {
	t.Parallel()
	a, drv := makeAdapter(t)
	drv.pool = &recordingPool{conns: []*recordingConn{{id: 77}}}

	conn, err := a.Connect(context.Background(), makeConnectCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	const sqlTpl = "SELECT 1 FROM t WHERE id = ?"
	a.PrepStmts().Set(conn.ID(), sqlTpl, true)
	if _, ok := a.PrepStmts().Get(conn.ID(), sqlTpl); !ok {
		t.Fatalf("PrepStmts.Set/Get sanity check failed for %q", conn.ID())
	}

	if err := conn.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, ok := a.PrepStmts().Get(conn.ID(), sqlTpl); ok {
		t.Errorf("PrepStmts cache entry for %q survived Close — DropConn not invoked", conn.ID())
	}
}
