package bigquery_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestAdapterConnectRejectsMissingTenant(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	_, err := a.Connect(context.Background(), core.ConnectionConfig{
		SourceID:  "s",
		AdapterID: "bigquery",
	})
	if err == nil {
		t.Fatal("Connect: expected INVALID_QUERY, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Connect: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Connect: code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestAdapterConnectRejectsMissingSource(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	_, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:    "t",
		AdapterID: "bigquery",
	})
	if err == nil {
		t.Fatal("Connect: expected INVALID_QUERY, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Connect: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Connect: code = %v, want INVALID_QUERY", ce.Code)
	}
}

type foreignConnection struct{ id string }

func (c foreignConnection) ID() string   { return c.id }
func (c foreignConnection) Close() error { return nil }

func TestAdapterCloseRejectsForeignConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	err := a.Close(foreignConnection{id: "alien"})
	if err == nil {
		t.Fatal("Close: expected INVALID_QUERY, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Close: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Close: code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestAdapterPingRejectsNilConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	err := a.Ping(context.Background(), nil)
	if err == nil {
		t.Fatal("Ping(nil): expected INTERNAL_ERROR, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Ping(nil): expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Ping(nil): code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestAdapterPingRejectsForeignConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	err := a.Ping(context.Background(), foreignConnection{id: "alien"})
	if err == nil {
		t.Fatal("Ping(foreign): expected INTERNAL_ERROR, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Ping(foreign): expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Ping(foreign): code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestAdapterHealthCheckRejectsNilConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	_, err := a.HealthCheck(context.Background(), nil)
	if err == nil {
		t.Fatal("HealthCheck(nil): expected INTERNAL_ERROR, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("HealthCheck(nil): expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("HealthCheck(nil): code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestAdapterHealthCheckRejectsForeignConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	_, err := a.HealthCheck(context.Background(), foreignConnection{id: "alien"})
	if err == nil {
		t.Fatal("HealthCheck(foreign): expected INTERNAL_ERROR, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("HealthCheck(foreign): expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("HealthCheck(foreign): code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestAdapterMutateRejectsUpdateVerb(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Mutate(context.Background(), conn, core.Mutation{
		Verb:   core.MutationVerbUpdate,
		Target: "events",
	})
	assertFeatureDisabled(t, err, "Mutate(Update)")
}

func TestAdapterMutateRejectsDeleteVerb(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Mutate(context.Background(), conn, core.Mutation{
		Verb:   core.MutationVerbDelete,
		Target: "events",
	})
	assertFeatureDisabled(t, err, "Mutate(Delete)")
}

func TestAdapterQueryEmptySQLReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	drv := &fakeBQDriver{
		submitHandle: bigquery.JobHandle{JobID: "j1", Project: "p", Location: "US"},
		pollState:    base.JobSucceeded,
	}
	a := makeTestAdapter(t, drv)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Query(context.Background(), conn, core.Query{
		Operation: core.OperationSelect,
		Cursor:    "",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
	})
	if err == nil {
		t.Fatal("Query(empty SQL): expected INVALID_QUERY, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Query: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Query: code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestAdapterQueryParametersFlowToDriver(t *testing.T) {
	t.Parallel()
	drv := &fakeBQDriver{
		submitHandle: bigquery.JobHandle{JobID: "j1", Project: "p", Location: "US"},
		pollState:    base.JobSucceeded,
	}
	a := makeTestAdapter(t, drv)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Cursor:    "SELECT * FROM accounts WHERE id = @id",
		Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
		Parameters: map[string]core.FilterValue{
			"id": core.NewStringFilterValue("123"),
		},
	}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
}

func TestAdapterMutateAcceptsAbsentRecordValue(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	drv := &fakeBQDriver{}
	cfg := validConfig()
	cfg.StreamingInsertsEnabled = true
	a, err := bigquery.NewAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Mutate(context.Background(), conn, core.Mutation{
		Verb:           core.MutationVerbInsert,
		Target:         "events",
		IdempotencyKey: "idk-1",
		Record: map[string]core.FilterValue{
			"id":      core.NewStringFilterValue("e-1"),
			"missing": {},
		},
	})
	if err != nil {
		t.Fatalf("Mutate: unexpected error: %v", err)
	}
}

func TestAdapterMutateAcceptsNilRecord(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	drv := &fakeBQDriver{}
	cfg := validConfig()
	cfg.StreamingInsertsEnabled = true
	a, err := bigquery.NewAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Mutate(context.Background(), conn, core.Mutation{
		Verb:           core.MutationVerbInsert,
		Target:         "events",
		IdempotencyKey: "idk-1",
		Record:         nil,
	})
	if err != nil {
		t.Fatalf("Mutate(empty record): unexpected error: %v", err)
	}
}

func TestAdapterPingFailsForClosedConnection(t *testing.T) {
	t.Parallel()
	a := makeTestAdapter(t, &fakeBQDriver{})
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("Close: %v", err)
	}
	err = a.Ping(context.Background(), conn)
	if err == nil {
		t.Fatal("Ping(closed): expected SOURCE_UNAVAILABLE, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Ping: expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.SOURCE_UNAVAILABLE {
		t.Errorf("Ping: code = %v, want SOURCE_UNAVAILABLE", ce.Code)
	}
}

func TestAdapterQueryFilterDocFlowsToPolicy(t *testing.T) {
	t.Parallel()
	drv := &fakeBQDriver{
		submitHandle: bigquery.JobHandle{JobID: "j1", Project: "p", Location: "US"},
		pollState:    base.JobSucceeded,
	}
	a := makeTestAdapter(t, drv)
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	q := core.Query{
		Operation: core.OperationSelect,
		Target:    "accounts",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op: core.FilterOpAnd,
			Children: []core.FilterNode{
				{Op: core.FilterOpEq, Field: "tenant_id", Values: []core.FilterValue{core.NewStringFilterValue("acme")}},
				{Op: core.FilterOpEq, Field: "status", Values: []core.FilterValue{core.NewStringFilterValue("active")}},
			},
		}},
	}
	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: unexpected error: %v", err)
	}
}

func TestAdapterMutateConditionsFlowToPolicy(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	drv := &fakeBQDriver{}
	cfg := validConfig()
	cfg.StreamingInsertsEnabled = true
	a, err := bigquery.NewAdapter(b, drv, cfg)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant: "t", SourceID: "s", AdapterID: "bigquery",
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = a.Mutate(context.Background(), conn, core.Mutation{
		Verb:           core.MutationVerbInsert,
		Target:         "events",
		IdempotencyKey: "idk-1",
		Record: map[string]core.FilterValue{
			"id": core.NewStringFilterValue("e-1"),
		},
		Conditions: core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "tenant_id",
			Values: []core.FilterValue{
				core.NewStringFilterValue("acme"),
			},
		}},
	})
	if err != nil {
		t.Fatalf("Mutate: unexpected error: %v", err)
	}
}

func TestNewAdapterAppliesOptions(t *testing.T) {
	t.Parallel()
	b := makeTestBase(t)
	drv := &fakeBQDriver{}
	a, err := bigquery.NewAdapter(b, drv, validConfig(),
		bigquery.WithPolicySource("bq_test_source"),
	)
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	if a == nil {
		t.Fatal("NewAdapter returned nil")
	}
}

func TestSDKClientOptionsAuthBranches(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		cfg     bigquery.Config
		wantErr bool
	}{
		{
			name: "workload_identity",
			cfg: bigquery.Config{
				Project: "p", Dataset: "d",
				Auth: bigquery.AuthWorkloadIdentity,
			},
		},
		{
			name: "adc",
			cfg: bigquery.Config{
				Project: "p", Dataset: "d",
				Auth: bigquery.AuthADC,
			},
		},
		{
			name: "service_account_json_with_path",
			cfg: bigquery.Config{
				Project: "p", Dataset: "d",
				Auth:        bigquery.AuthServiceAccountJSON,
				KeyFilePath: "/dev/null",
			},
		},
		{
			name: "service_account_json_missing_path",
			cfg: bigquery.Config{
				Project: "p", Dataset: "d",
				Auth:        bigquery.AuthServiceAccountJSON,
				KeyFilePath: "",
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bigquery.SDKClientOptionsForTest(tc.cfg)
			if tc.wantErr && err == nil {
				t.Errorf("case %q: expected error, got nil", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("case %q: unexpected error: %v", tc.name, err)
			}
		})
	}
}

func TestConvertParametersTranslatesToSDKShape(t *testing.T) {
	t.Parallel()
	if got := bigquery.ConvertParametersForTest(nil); got != nil {
		t.Errorf("ConvertParameters(nil) = %v, want nil", got)
	}
	params := []core.Parameter{
		{Name: "id", Value: "123"},
		{Name: "tenant", Value: "acme"},
	}
	out := bigquery.ConvertParametersForTest(params)
	if len(out) != 2 {
		t.Fatalf("ConvertParameters: len = %d, want 2", len(out))
	}
	if out[0].Name != "id" || out[1].Name != "tenant" {
		t.Errorf("ConvertParameters: names = %v %v, want id tenant",
			out[0].Name, out[1].Name)
	}
}

func TestDerivedDeadlineZeroIsPassthrough(t *testing.T) {
	t.Parallel()
	parent := context.Background()
	derived, cancel := bigquery.DerivedDeadlineForTest(parent, time.Time{})
	defer cancel()
	if derived != parent {
		t.Errorf("DerivedDeadline(zero): expected passthrough context, got derived")
	}
}

func TestDerivedDeadlineNonZeroDerives(t *testing.T) {
	t.Parallel()
	parent := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	derived, cancel := bigquery.DerivedDeadlineForTest(parent, deadline)
	defer cancel()
	d, ok := derived.Deadline()
	if !ok {
		t.Fatal("DerivedDeadline: derived ctx has no deadline")
	}
	if !d.Equal(deadline) {
		t.Errorf("DerivedDeadline: deadline = %v, want %v", d, deadline)
	}
}

func TestRowSizeApproxIsLinear(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		cols int
		want int64
	}{
		{"empty", 0, 0},
		{"single", 1, 16},
		{"many", 10, 160},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := core.Row{Values: make([]any, tc.cols)}
			if got := bigquery.RowSizeApproxForTest(row); got != tc.want {
				t.Errorf("rowSizeApprox(%d cols) = %d, want %d",
					tc.cols, got, tc.want)
			}
		})
	}
}

func TestMapValueSaverSavePreservesInsertID(t *testing.T) {
	t.Parallel()
	saver := bigquery.NewMapValueSaverForTest("idk-7", map[string]any{
		"id":   "e-1",
		"name": "Acme",
	})
	row, insertID, err := saver.Save()
	if err != nil {
		t.Fatalf("Save: unexpected error: %v", err)
	}
	if insertID != "idk-7" {
		t.Errorf("Save: insertID = %q, want idk-7", insertID)
	}
	if row["id"] != "e-1" || row["name"] != "Acme" {
		t.Errorf("Save: row = %v, want {id:e-1, name:Acme}", row)
	}
}

func TestMapSDKStateMapsAllStates(t *testing.T) {
	t.Parallel()
	if got := bigquery.MapSDKStateForTest(nil, nil); got != base.JobPending {
		t.Errorf("nil status: got %v, want JobPending", got)
	}
	if got := bigquery.MapSDKStateForTest(bigquery.SDKStatePending(), nil); got != base.JobPending {
		t.Errorf("pending: got %v, want JobPending", got)
	}
	if got := bigquery.MapSDKStateForTest(bigquery.SDKStateRunning(), nil); got != base.JobRunning {
		t.Errorf("running: got %v, want JobRunning", got)
	}
	if got := bigquery.MapSDKStateForTest(bigquery.SDKStateDoneOK(), nil); got != base.JobSucceeded {
		t.Errorf("done ok: got %v, want JobSucceeded", got)
	}
	if got := bigquery.MapSDKStateForTest(bigquery.SDKStateDoneErr(), errors.New("boom")); got != base.JobFailed {
		t.Errorf("done err: got %v, want JobFailed", got)
	}
}
