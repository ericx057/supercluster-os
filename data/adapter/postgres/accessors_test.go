package postgres

import (
	"strconv"
	"testing"
	"time"
)

func TestPgAdmission_CapacityMatchesConfig(t *testing.T) {
	t.Parallel()
	const want = 7
	a := newPgAdmission(want)
	if got := a.Capacity(); got != want {
		t.Errorf("Capacity() = %d, want %d", got, want)
	}
}

func TestPgAdmission_CapacityZeroFallsBackToDefault(t *testing.T) {
	t.Parallel()
	const specDefault = 1000
	for _, n := range []int{0, -1, -100} {
		n := n
		t.Run("max_in_flight="+strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			a := newPgAdmission(n)
			if got := a.Capacity(); got != specDefault {
				t.Errorf("newPgAdmission(%d).Capacity() = %d, want %d", n, got, specDefault)
			}
		})
	}
}

func TestPgResultStream_ErrIsNilOnCleanEOS(t *testing.T) {
	t.Parallel()

	out := make(chan []any)
	close(out)
	errCh := make(chan error, 1)
	errCh <- nil

	s := &pgResultStream{
		out:   out,
		errCh: errCh,
		cursor: &pgCursor{
			conn: &fakeConn{},
		},
	}

	if err := s.Err(); err != nil {
		t.Errorf("Err() before Next = %v, want nil", err)
	}
}

func TestPostgresAdapter_AccessorsAfterConstruction(t *testing.T) {
	t.Parallel()

	a := makeTestAdapter(t)

	if got := a.ID(); got != "postgres" {
		t.Errorf("ID() = %q, want %q", got, "postgres")
	}

	if got := a.Version(); got == "" {
		t.Error("Version() returned empty string")
	}

	caps := a.Capabilities()
	want := Capabilities()
	if caps.SupportsStreaming != want.SupportsStreaming {
		t.Errorf("SupportsStreaming: got %v, want %v", caps.SupportsStreaming, want.SupportsStreaming)
	}
	if caps.SupportsTransactions != want.SupportsTransactions {
		t.Errorf("SupportsTransactions: got %v, want %v", caps.SupportsTransactions, want.SupportsTransactions)
	}
	if caps.SupportsSubscriptions {
		t.Error("SupportsSubscriptions: want false")
	}
	if caps.ConsistencyModel != want.ConsistencyModel {
		t.Errorf("ConsistencyModel: got %v, want %v", caps.ConsistencyModel, want.ConsistencyModel)
	}
}

func TestPostgresAdapter_StatementTimeoutDefaultsWhenUnset(t *testing.T) {
	t.Parallel()

	a := makeAdapterFromCfg(t, PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 0,
	})
	if got := a.statementTimeoutMS(); got != 30000 {
		t.Errorf("statementTimeoutMS() = %d, want 30000", got)
	}
}

func TestPostgresAdapter_StatementTimeoutFromConfig(t *testing.T) {
	t.Parallel()

	a := makeAdapterFromCfg(t, PgConfig{
		Host:             "localhost",
		Port:             5432,
		Database:         "db",
		StatementTimeout: 15 * time.Second,
	})
	if got := a.statementTimeoutMS(); got != 15000 {
		t.Errorf("statementTimeoutMS() = %d, want 15000", got)
	}
}

func makeAdapterFromCfg(t *testing.T, cfg PgConfig) *PostgresAdapter {
	t.Helper()
	b := makeTestBaseAdapter(t)
	a, err := NewPostgresAdapter(b, &fakeDriver{}, cfg)
	if err != nil {
		t.Fatalf("NewPostgresAdapter: %v", err)
	}
	return a
}
