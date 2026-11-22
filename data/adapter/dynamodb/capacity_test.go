package dynamodb_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

type loggedEvent struct {
	level base.LogLevel
	msg   string
	attrs map[string]string
}

type recordingObserver struct {
	mu     sync.Mutex
	events []loggedEvent
}

func (r *recordingObserver) RecordOp(_ context.Context, _ base.OpInfo) {}

func (r *recordingObserver) StartSpan(ctx context.Context, _ string, _ map[string]string) (context.Context, base.SpanCloser) {
	return ctx, base.SpanCloserFunc(func() {})
}

func (r *recordingObserver) Log(_ context.Context, level base.LogLevel, msg string, attrs map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	copyAttrs := make(map[string]string, len(attrs))
	for k, v := range attrs {
		copyAttrs[k] = v
	}
	r.events = append(r.events, loggedEvent{level: level, msg: msg, attrs: copyAttrs})
}

func (r *recordingObserver) pressureEvents() []loggedEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]loggedEvent, 0, len(r.events))
	for _, e := range r.events {
		if e.msg == "dynamodb_capacity_pressure" {
			out = append(out, e)
		}
	}
	return out
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 5, 17, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func makeProvisionedCfg() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options: map[string]string{
			"region":                 "us-east-1",
			"tables":                 "Orders",
			"capacity_mode":          "provisioned",
			"provisioned_rcu_Orders": "100",
			"provisioned_wcu_Orders": "50",
			"pk_Orders":              "id",
		},
	}
}

func makePayPerRequestCfg() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "Orders",
			"capacity_mode": "pay_per_request",
			"pk_Orders":     "id",
		},
	}
}

func makeProvisionedNoAllocCfg() core.ConnectionConfig {
	return core.ConnectionConfig{
		Tenant:    "t1",
		SourceID:  "s1",
		AdapterID: "dynamodb",
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "Orders",
			"capacity_mode": "provisioned",
			"pk_Orders":     "id",
		},
	}
}

func buildAdapterForCapacity(t *testing.T, clock *fakeClock, cfg core.ConnectionConfig) (*dyn.DynamoDBAdapter, *recordingObserver, core.Connection) {
	t.Helper()
	drv := dyn.NewFakeDriver()
	obs := &recordingObserver{}
	a, err := dyn.NewDynamoDBAdapter(drv, obs, testSandbox{}, dyn.WithCapacityNow(clock.Now))
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, obs, conn
}

func rwCC(table string, r, w float64) *dyn.ConsumedCapacity {
	return &dyn.ConsumedCapacity{
		TableName:          table,
		ReadCapacityUnits:  r,
		WriteCapacityUnits: w,
	}
}

func TestCapacity_Provisioned_Over70Pct_EmitsOnce(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makeProvisionedCfg())
	defer conn.Close()

	a.Capacity().Report(context.Background(), rwCC("Orders", 80, 0))

	events := obs.pressureEvents()
	if len(events) != 1 {
		t.Fatalf("emitted %d events, want 1", len(events))
	}
	ev := events[0]
	if ev.level != base.LogLevelWarn {
		t.Errorf("level = %v, want Warn", ev.level)
	}
	if ev.attrs["table"] != "Orders" {
		t.Errorf("attrs[table] = %q, want Orders", ev.attrs["table"])
	}
	if ev.attrs["kind"] != "rcu" {
		t.Errorf("attrs[kind] = %q, want rcu", ev.attrs["kind"])
	}
	if ev.attrs["allocated_rcu"] == "" {
		t.Errorf("attrs[allocated_rcu] empty")
	}
	if ev.attrs["consumed_rcu"] == "" {
		t.Errorf("attrs[consumed_rcu] empty")
	}
	if ev.attrs["ratio"] == "" {
		t.Errorf("attrs[ratio] empty")
	}
}

func TestCapacity_Provisioned_Below70Pct_DoesNotEmit(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makeProvisionedCfg())
	defer conn.Close()

	a.Capacity().Report(context.Background(), rwCC("Orders", 50, 0))

	if got := len(obs.pressureEvents()); got != 0 {
		t.Errorf("emitted %d events, want 0", got)
	}
}

func TestCapacity_PayPerRequest_NeverEmits(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makePayPerRequestCfg())
	defer conn.Close()

	a.Capacity().Report(context.Background(), rwCC("Orders", 1000, 1000))

	if got := len(obs.pressureEvents()); got != 0 {
		t.Errorf("emitted %d events on PPR, want 0", got)
	}
}

func TestCapacity_NoAllocation_NeverEmits(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makeProvisionedNoAllocCfg())
	defer conn.Close()

	a.Capacity().Report(context.Background(), rwCC("Orders", 9000, 9000))

	if got := len(obs.pressureEvents()); got != 0 {
		t.Errorf("emitted %d events with no allocation, want 0", got)
	}
}

func TestCapacity_DebounceWithinMinute_OneEmit(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makeProvisionedCfg())
	defer conn.Close()

	for i := 0; i < 10; i++ {
		a.Capacity().Report(context.Background(), rwCC("Orders", 90, 0))
		clock.Advance(2 * time.Second)
	}

	if got := len(obs.pressureEvents()); got != 1 {
		t.Errorf("emitted %d events within debounce window, want 1", got)
	}
}

func TestCapacity_DebounceAfterMinute_SecondEmit(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makeProvisionedCfg())
	defer conn.Close()

	a.Capacity().Report(context.Background(), rwCC("Orders", 90, 0))
	clock.Advance(61 * time.Second)
	a.Capacity().Report(context.Background(), rwCC("Orders", 90, 0))

	if got := len(obs.pressureEvents()); got != 2 {
		t.Errorf("emitted %d events across two minutes, want 2", got)
	}
}

func TestCapacity_RCUAndWCU_TrackedIndependently(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, obs, conn := buildAdapterForCapacity(t, clock, makeProvisionedCfg())
	defer conn.Close()

	a.Capacity().Report(context.Background(), rwCC("Orders", 80, 10))

	events := obs.pressureEvents()
	if len(events) != 1 {
		t.Fatalf("emitted %d events, want 1 (rcu-only)", len(events))
	}
	if events[0].attrs["kind"] != "rcu" {
		t.Errorf("kind = %q, want rcu", events[0].attrs["kind"])
	}

	clock.Advance(61 * time.Second)
	a.Capacity().Report(context.Background(), rwCC("Orders", 10, 45))

	events = obs.pressureEvents()
	if len(events) != 2 {
		t.Fatalf("emitted %d events after wcu over-threshold, want 2", len(events))
	}
	if events[1].attrs["kind"] != "wcu" {
		t.Errorf("second kind = %q, want wcu", events[1].attrs["kind"])
	}
}

func TestCapacity_ConcurrentReports_RaceFree(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	a, _, conn := buildAdapterForCapacity(t, clock, makeProvisionedCfg())
	defer conn.Close()

	const goroutines = 64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	var counter atomic.Int32
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 16; j++ {
				a.Capacity().Report(context.Background(), rwCC("Orders", 80, 30))
				counter.Add(1)
			}
		}()
	}
	wg.Wait()
	if counter.Load() != int32(goroutines*16) {
		t.Errorf("counter = %d, want %d", counter.Load(), goroutines*16)
	}
}

func TestCapacity_Integration_QueryReportsToCapacity(t *testing.T) {
	t.Parallel()

	drv := dyn.NewFakeDriver()
	drv.RegisterTable(dyn.TableDescription{
		TableName:   "Orders",
		TableStatus: "ACTIVE",
		KeySchema: []dyn.KeySchemaElement{
			{AttributeName: "id", KeyType: "HASH"},
		},
	})
	clock := newFakeClock()
	obs := &recordingObserver{}
	a, err := dyn.NewDynamoDBAdapter(drv, obs, testSandbox{}, dyn.WithCapacityNow(clock.Now))
	if err != nil {
		t.Fatalf("NewDynamoDBAdapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), makeProvisionedCfg())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer conn.Close()

	clients := drv.LastClients()
	if len(clients) != 1 {
		t.Fatalf("clients = %d, want 1", len(clients))
	}
	clients[0].InjectNextCapacity(dyn.ConsumedCapacity{TableName: "Orders", ReadCapacityUnits: 80})

	q := core.Query{
		Source:    "s1",
		Operation: core.OperationSelect,
		Target:    "Orders",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "id",
			Values: []core.FilterValue{core.NewStringFilterValue("k1")},
		}},
		Consistency: core.ConsistencyStrong,
	}

	if _, err := a.Query(context.Background(), conn, q); err != nil {
		t.Fatalf("Query: %v", err)
	}

	if got := len(obs.pressureEvents()); got != 1 {
		t.Errorf("Query path emitted %d events, want 1", got)
	}
}
