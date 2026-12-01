package mongodb

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type recordingMongoDriver struct {
	client  *recordingMongoClient
	dials   int
	OpenErr error
}

func (d *recordingMongoDriver) Open(_ context.Context, _ MongoConfig) (Client, error) {
	d.dials++
	if d.OpenErr != nil {
		return nil, d.OpenErr
	}
	if d.client == nil {
		d.client = &recordingMongoClient{
			databases: map[string]*recordingMongoDatabase{},
		}
	}
	return d.client, nil
}

type recordingMongoClient struct {
	databases map[string]*recordingMongoDatabase
	pings     int
	closes    int
	PingErr   error
	CloseErr  error
}

func (c *recordingMongoClient) Database(name string) Database {
	if db, ok := c.databases[name]; ok {
		return db
	}
	db := &recordingMongoDatabase{name: name}
	c.databases[name] = db
	return db
}

func (c *recordingMongoClient) Ping(_ context.Context) error {
	c.pings++
	return c.PingErr
}

func (c *recordingMongoClient) Close(_ context.Context) error {
	c.closes++
	return c.CloseErr
}

func (c *recordingMongoClient) StartSession() (Session, error) {
	return &noopMongoSession{}, nil
}

type noopMongoSession struct{}

func (noopMongoSession) StartTransaction(_ TransactionOptions) error { return nil }
func (noopMongoSession) CommitTransaction(_ context.Context) error   { return nil }
func (noopMongoSession) AbortTransaction(_ context.Context) error    { return nil }
func (noopMongoSession) EndSession(_ context.Context)                {}
func (noopMongoSession) Bind(ctx context.Context) context.Context    { return ctx }

type recordingMongoDatabase struct {
	name string
}

func (db *recordingMongoDatabase) Collection(_ string) Collection { return nil }
func (db *recordingMongoDatabase) ListCollectionNames(_ context.Context) ([]string, error) {
	return nil, nil
}
func (db *recordingMongoDatabase) RunCommand(_ context.Context, _ map[string]any) ([]byte, error) {
	return nil, nil
}

type codedError struct {
	code int
	msg  string
}

func (e codedError) Error() string { return e.msg }
func (e codedError) Code() int     { return e.code }

type foreignConn struct{}

func (c *foreignConn) ID() string   { return "foreign" }
func (c *foreignConn) Close() error { return nil }

func makeMongoCfg() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "mongodb",
		Options: map[string]string{
			"host":        "localhost",
			"port":        "27017",
			"database":    "testdb",
			"replica_set": "rs0",
		},
	}
}

func makeRecordingAdapter(t *testing.T) (*MongoDBAdapter, *recordingMongoDriver) {
	t.Helper()
	drv := &recordingMongoDriver{}
	a, err := NewMongoDBAdapter(drv, &mongoTestObserver{}, &mongoTestSandbox{})
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	if a == nil {
		t.Fatal("NewMongoDBAdapter: returned nil adapter")
	}
	return a, drv
}

func TestNewMongoDBAdapter_RequiresDriver(t *testing.T) {
	t.Parallel()
	a, err := NewMongoDBAdapter(nil, &mongoTestObserver{}, &mongoTestSandbox{})
	if a != nil {
		t.Errorf("NewMongoDBAdapter(nil driver): adapter = %v, want nil", a)
	}
	if err == nil {
		t.Fatal("NewMongoDBAdapter(nil driver): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("NewMongoDBAdapter(nil driver): err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("NewMongoDBAdapter(nil driver): code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestNewMongoDBAdapter_RequiresObserver(t *testing.T) {
	t.Parallel()
	a, err := NewMongoDBAdapter(&fakeDriver{}, nil, &mongoTestSandbox{})
	if a != nil {
		t.Errorf("NewMongoDBAdapter(nil observer): adapter = %v, want nil", a)
	}
	if err == nil {
		t.Fatal("NewMongoDBAdapter(nil observer): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("NewMongoDBAdapter(nil observer): err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("NewMongoDBAdapter(nil observer): code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestNewMongoDBAdapter_RequiresSandbox(t *testing.T) {
	t.Parallel()
	a, err := NewMongoDBAdapter(&fakeDriver{}, &mongoTestObserver{}, nil)
	if a != nil {
		t.Errorf("NewMongoDBAdapter(nil sandbox): adapter = %v, want nil", a)
	}
	if err == nil {
		t.Fatal("NewMongoDBAdapter(nil sandbox): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("NewMongoDBAdapter(nil sandbox): err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("NewMongoDBAdapter(nil sandbox): code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDBAdapter_ID_StableMongoDB(t *testing.T) {
	t.Parallel()
	a, _ := makeMongoAdapter(t)
	if a.ID() != core.AdapterID("mongodb") {
		t.Errorf("ID() = %q, want %q", a.ID(), "mongodb")
	}
}

func TestMongoDBAdapter_Version_Default(t *testing.T) {
	t.Parallel()
	a, _ := makeMongoAdapter(t)
	if a.Version() == "" {
		t.Error("Version(): empty string")
	}
}

func TestMongoDBAdapter_Version_OverridableViaOption(t *testing.T) {
	t.Parallel()
	drv := &fakeDriver{}
	a, err := NewMongoDBAdapter(drv, &mongoTestObserver{}, &mongoTestSandbox{},
		WithAdapterVersion("v9.9.9"))
	if err != nil {
		t.Fatalf("NewMongoDBAdapter: %v", err)
	}
	if got := a.Version(); got != "v9.9.9" {
		t.Errorf("Version() = %q, want %q", got, "v9.9.9")
	}
}

func TestMongoDBAdapter_Connect_HappyPath(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if conn == nil {
		t.Fatal("Connect: returned nil Connection")
	}
	defer conn.Close()
	if drv.dials != 1 {
		t.Errorf("dial count = %d, want 1", drv.dials)
	}
	if conn.ID() == "" {
		t.Error("Connection.ID(): empty string")
	}
}

func TestMongoDBAdapter_Connect_BadConfig_ReturnsInvalidQuery(t *testing.T) {
	t.Parallel()
	a, _ := makeRecordingAdapter(t)
	cfg := makeMongoCfg()
	cfg.Options["pool_size"] = "abc"
	conn, err := a.Connect(context.Background(), cfg)
	if conn != nil {
		t.Errorf("Connect(bad cfg): conn = %v, want nil", conn)
	}
	if err == nil {
		t.Fatal("Connect(bad cfg): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Connect(bad cfg): err is %T, want *core.Error", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Connect(bad cfg): code = %v, want INVALID_QUERY", ce.Code)
	}
}

func TestMongoDBAdapter_Connect_DriverError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	drv.OpenErr = codedError{code: 18, msg: "AuthenticationFailed"}
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if conn != nil {
		t.Errorf("Connect(auth fail): conn = %v, want nil", conn)
	}
	if err == nil {
		t.Fatal("Connect(auth fail): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Connect(auth fail): err is %T, want *core.Error", err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("Connect(auth fail): code = %v, want PERMISSION_DENIED", ce.Code)
	}
}

func TestMongoDBAdapter_Connect_Idempotent(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	c1, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect #1: %v", err)
	}
	defer c1.Close()
	c2, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect #2: %v", err)
	}
	defer c2.Close()
	if drv.dials != 2 {
		t.Errorf("dial count after two Connects = %d, want 2", drv.dials)
	}
}

func TestMongoDBAdapter_Ping_HappyPath(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()
	if err := a.Ping(context.Background(), conn); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if drv.client == nil {
		t.Fatal("recordingMongoDriver.client: nil after Connect")
	}
	if drv.client.pings != 1 {
		t.Errorf("client.pings = %d, want 1", drv.client.pings)
	}
}

func TestMongoDBAdapter_Ping_WrongConnectionType(t *testing.T) {
	t.Parallel()
	a, _ := makeRecordingAdapter(t)
	err := a.Ping(context.Background(), &foreignConn{})
	if err == nil {
		t.Fatal("Ping(foreign): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Ping(foreign): err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Ping(foreign): code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestMongoDBAdapter_Ping_DriverError_WrappedViaErrMap(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()
	drv.client.PingErr = codedError{code: 50, msg: "MaxTimeMSExpired"}
	pingErr := a.Ping(context.Background(), conn)
	if pingErr == nil {
		t.Fatal("Ping(timeout): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(pingErr, &ce) {
		t.Fatalf("Ping(timeout): err is %T, want *core.Error", pingErr)
	}
	if ce.Code != core.QUERY_TIMEOUT {
		t.Errorf("Ping(timeout): code = %v, want QUERY_TIMEOUT", ce.Code)
	}
}

func TestMongoDBAdapter_HealthCheck_HappyPath_ReturnsHealthy(t *testing.T) {
	t.Parallel()
	a, _ := makeRecordingAdapter(t)
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()
	h, err := a.HealthCheck(context.Background(), conn)
	if err != nil {
		t.Fatalf("HealthCheck: %v", err)
	}
	if h.Status != core.HealthHealthy {
		t.Errorf("Health.Status = %v, want HealthHealthy", h.Status)
	}
	if _, ok := h.Detail["database"]; !ok {
		t.Errorf("Health.Detail missing 'database' key; got %v", h.Detail)
	}
	if _, ok := h.Detail["replica_set"]; !ok {
		t.Errorf("Health.Detail missing 'replica_set' key; got %v", h.Detail)
	}
}

func TestMongoDBAdapter_HealthCheck_PingFails_ReturnsUnhealthyAndError(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()
	drv.client.PingErr = codedError{code: 18, msg: "AuthenticationFailed"}
	h, hErr := a.HealthCheck(context.Background(), conn)
	if hErr == nil {
		t.Fatal("HealthCheck(ping fail): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(hErr, &ce) {
		t.Fatalf("HealthCheck(ping fail): err is %T, want *core.Error", hErr)
	}
	if h.Status != core.HealthUnhealthy {
		t.Errorf("HealthCheck(ping fail): Status = %v, want HealthUnhealthy", h.Status)
	}
}

func TestMongoDBAdapter_Close_HappyPath_Idempotent(t *testing.T) {
	t.Parallel()
	a, drv := makeRecordingAdapter(t)
	conn, err := a.Connect(context.Background(), makeMongoCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := a.Close(conn); err != nil {
		t.Fatalf("Close #1: %v", err)
	}
	if drv.client.closes != 1 {
		t.Errorf("client.closes after Close #1 = %d, want 1", drv.client.closes)
	}
	if err := a.Close(conn); err != nil {
		t.Errorf("Close #2: expected nil on idempotent call, got %v", err)
	}
	if drv.client.closes != 1 {
		t.Errorf("client.closes after Close #2 = %d, want 1 (idempotent)", drv.client.closes)
	}
}

func TestMongoDBAdapter_Close_WrongConnectionType_ReturnsInternalError(t *testing.T) {
	t.Parallel()
	a, _ := makeRecordingAdapter(t)
	err := a.Close(&foreignConn{})
	if err == nil {
		t.Fatal("Close(foreign): expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("Close(foreign): err is %T, want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Close(foreign): code = %v, want INTERNAL_ERROR", ce.Code)
	}
}
