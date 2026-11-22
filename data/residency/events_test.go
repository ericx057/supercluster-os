package residency

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestEvents_NoUnsafeFields(t *testing.T) {
	t.Parallel()
	types := []reflect.Type{
		reflect.TypeOf(ResidencyDecisionEvent{}),
		reflect.TypeOf(KeyReplicatedEvent{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if !f.IsExported() {
				continue
			}
			switch {
			case f.Type.Kind() == reflect.Interface:
				t.Errorf("%s.%s: interface field allows arbitrary value leak", typ.Name(), f.Name)
			case f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8:
				t.Errorf("%s.%s: []byte field allows raw payload leak", typ.Name(), f.Name)
			case f.Type.Kind() == reflect.Map && f.Type.Elem().Kind() == reflect.Interface:
				t.Errorf("%s.%s: map[?]any field allows arbitrary value leak", typ.Name(), f.Name)
			}
			if _, ok := f.Tag.Lookup("json"); !ok {
				t.Errorf("%s.%s: missing json tag", typ.Name(), f.Name)
			}
		}
	}
}

func sampleTimestamp(t *testing.T) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339Nano, "2026-05-28T15:04:05.123456789Z")
	if err != nil {
		t.Fatalf("sampleTimestamp: %v", err)
	}
	return ts
}

func TestNewResidencyDecisionEvent_Allow(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	region := mustRegion(t, "us-east-1")
	d := Allow("tenant-a", region)
	ev := NewResidencyDecisionEvent("evt-1", d, ts)

	if ev.EventID != "evt-1" {
		t.Fatalf("EventID = %q want evt-1", ev.EventID)
	}
	if ev.TenantID != "tenant-a" {
		t.Fatalf("TenantID = %q want tenant-a", ev.TenantID)
	}
	if !ev.Allowed {
		t.Fatalf("Allowed = false, want true")
	}
	if ev.Kind != "ALLOWED" {
		t.Fatalf("Kind = %q want ALLOWED", ev.Kind)
	}
	if ev.Reason != "" {
		t.Fatalf("Reason = %q want empty", ev.Reason)
	}
	if ev.Region != "us-east-1" {
		t.Fatalf("Region = %q want us-east-1", ev.Region)
	}
	if ev.RedirectRegion != "" {
		t.Fatalf("RedirectRegion = %q want empty", ev.RedirectRegion)
	}
	if !ev.Timestamp.Equal(ts) {
		t.Fatalf("Timestamp = %v want %v", ev.Timestamp, ts)
	}
}

func TestNewResidencyDecisionEvent_DenyWithHint(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	region := mustRegion(t, "us-east-1")
	hintRegion := mustRegion(t, "eu-central-1")
	d := Deny("tenant-a", region, ViolationConnect, "connect outside allowed regions", RedirectHint{Region: hintRegion})
	ev := NewResidencyDecisionEvent("evt-2", d, ts)

	if ev.Allowed {
		t.Fatalf("Allowed = true, want false")
	}
	if ev.Kind != ViolationConnect.String() {
		t.Fatalf("Kind = %q want %q", ev.Kind, ViolationConnect.String())
	}
	if ev.Reason != "connect outside allowed regions" {
		t.Fatalf("Reason = %q want sanitised reason", ev.Reason)
	}
	if ev.RedirectRegion != "eu-central-1" {
		t.Fatalf("RedirectRegion = %q want eu-central-1", ev.RedirectRegion)
	}
	if ev.Region != "us-east-1" {
		t.Fatalf("Region = %q want us-east-1", ev.Region)
	}
}

func TestNewResidencyDecisionEvent_DenyWithoutHint(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	region := mustRegion(t, "us-east-1")
	d := Deny("tenant-a", region, ViolationRegistration, "outside allowed regions", RedirectHint{})
	ev := NewResidencyDecisionEvent("evt-3", d, ts)

	if ev.Kind != ViolationRegistration.String() {
		t.Fatalf("Kind = %q want %q", ev.Kind, ViolationRegistration.String())
	}
	if ev.RedirectRegion != "" {
		t.Fatalf("RedirectRegion = %q want empty when hint is zero", ev.RedirectRegion)
	}
}

func TestResidencyDecisionEvent_Validate(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	base := ResidencyDecisionEvent{
		EventID:   "evt-1",
		TenantID:  "tenant-a",
		Allowed:   true,
		Kind:      "ALLOWED",
		Region:    "us-east-1",
		Timestamp: ts,
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("baseline Validate(): %v", err)
	}

	cases := []struct {
		name string
		mut  func(ev *ResidencyDecisionEvent)
	}{
		{"empty_event_id", func(ev *ResidencyDecisionEvent) { ev.EventID = "" }},
		{"empty_tenant", func(ev *ResidencyDecisionEvent) { ev.TenantID = "" }},
		{"empty_region", func(ev *ResidencyDecisionEvent) { ev.Region = "" }},
		{"zero_timestamp", func(ev *ResidencyDecisionEvent) { ev.Timestamp = time.Time{} }},
		{"empty_kind", func(ev *ResidencyDecisionEvent) { ev.Kind = "" }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev := base
			c.mut(&ev)
			err := ev.Validate()
			if err == nil {
				t.Fatalf("%s: want error", c.name)
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("%s: want *core.Error, got %T", c.name, err)
			}
			if ce.Code != core.INVALID_QUERY {
				t.Fatalf("%s: code = %v want INVALID_QUERY", c.name, ce.Code)
			}
		})
	}
}

func TestResidencyDecisionEvent_JSONRoundTrip(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	in := ResidencyDecisionEvent{
		EventID:        "evt-9",
		TenantID:       "tenant-a",
		Allowed:        false,
		Kind:           ViolationRequest.String(),
		Reason:         "request landed outside allowed regions",
		Region:         "us-east-1",
		RedirectRegion: "eu-central-1",
		Timestamp:      ts,
	}
	blob, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var out ResidencyDecisionEvent
	if err := json.Unmarshal(blob, &out); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round-trip mismatch:\n in = %+v\nout = %+v", in, out)
	}
}

func TestResidencyDecisionEvent_JSONOmitsEmptyRedirect(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	in := ResidencyDecisionEvent{
		EventID:   "evt-10",
		TenantID:  "tenant-a",
		Allowed:   true,
		Kind:      "ALLOWED",
		Region:    "us-east-1",
		Timestamp: ts,
	}
	blob, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(blob) == "" {
		t.Fatalf("Marshal returned empty payload")
	}
	if hasField(t, blob, "redirect_region") {
		t.Fatalf("redirect_region present for allow event: %s", string(blob))
	}
}

func TestKeyReplicatedEvent_Validate(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	base := KeyReplicatedEvent{
		EventID:      "evt-k1",
		TenantID:     "tenant-a",
		KeyID:        "cmk-abc123",
		SourceRegion: "us-east-1",
		TargetRegion: "eu-central-1",
		Timestamp:    ts,
	}
	if err := base.Validate(); err != nil {
		t.Fatalf("baseline Validate(): %v", err)
	}

	cases := []struct {
		name string
		mut  func(ev *KeyReplicatedEvent)
	}{
		{"empty_event_id", func(ev *KeyReplicatedEvent) { ev.EventID = "" }},
		{"empty_tenant", func(ev *KeyReplicatedEvent) { ev.TenantID = "" }},
		{"empty_key_id", func(ev *KeyReplicatedEvent) { ev.KeyID = "" }},
		{"empty_source_region", func(ev *KeyReplicatedEvent) { ev.SourceRegion = "" }},
		{"empty_target_region", func(ev *KeyReplicatedEvent) { ev.TargetRegion = "" }},
		{"zero_timestamp", func(ev *KeyReplicatedEvent) { ev.Timestamp = time.Time{} }},
		{"same_source_target", func(ev *KeyReplicatedEvent) { ev.TargetRegion = ev.SourceRegion }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev := base
			c.mut(&ev)
			err := ev.Validate()
			if err == nil {
				t.Fatalf("%s: want error", c.name)
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("%s: want *core.Error, got %T", c.name, err)
			}
			if ce.Code != core.INVALID_QUERY {
				t.Fatalf("%s: code = %v want INVALID_QUERY", c.name, ce.Code)
			}
		})
	}
}

func TestKeyReplicatedEvent_JSONRoundTrip(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	in := KeyReplicatedEvent{
		EventID:      "evt-k2",
		TenantID:     "tenant-a",
		KeyID:        "cmk-abc123",
		SourceRegion: "us-east-1",
		TargetRegion: "eu-central-1",
		Timestamp:    ts,
	}
	blob, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var out KeyReplicatedEvent
	if err := json.Unmarshal(blob, &out); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round-trip mismatch:\n in = %+v\nout = %+v", in, out)
	}
}

func TestFakeSink_RecordsValidEvents(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	sink := NewFakeSink()

	dec := ResidencyDecisionEvent{
		EventID:   "evt-1",
		TenantID:  "tenant-a",
		Allowed:   true,
		Kind:      "ALLOWED",
		Region:    "us-east-1",
		Timestamp: ts,
	}
	if err := sink.OnDecision(context.Background(), dec); err != nil {
		t.Fatalf("OnDecision: %v", err)
	}

	rep := KeyReplicatedEvent{
		EventID:      "evt-k1",
		TenantID:     "tenant-a",
		KeyID:        "cmk-abc",
		SourceRegion: "us-east-1",
		TargetRegion: "eu-central-1",
		Timestamp:    ts,
	}
	if err := sink.OnKeyReplicated(context.Background(), rep); err != nil {
		t.Fatalf("OnKeyReplicated: %v", err)
	}

	decisions := sink.Decisions()
	if len(decisions) != 1 || decisions[0] != dec {
		t.Fatalf("Decisions() = %+v want [%+v]", decisions, dec)
	}
	reps := sink.Replications()
	if len(reps) != 1 || reps[0] != rep {
		t.Fatalf("Replications() = %+v want [%+v]", reps, rep)
	}
}

func TestFakeSink_DefensiveCopy(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	sink := NewFakeSink()
	dec := ResidencyDecisionEvent{
		EventID:   "evt-1",
		TenantID:  "tenant-a",
		Allowed:   true,
		Kind:      "ALLOWED",
		Region:    "us-east-1",
		Timestamp: ts,
	}
	if err := sink.OnDecision(context.Background(), dec); err != nil {
		t.Fatalf("OnDecision: %v", err)
	}
	rep := KeyReplicatedEvent{
		EventID:      "evt-k1",
		TenantID:     "tenant-a",
		KeyID:        "cmk-abc",
		SourceRegion: "us-east-1",
		TargetRegion: "eu-central-1",
		Timestamp:    ts,
	}
	if err := sink.OnKeyReplicated(context.Background(), rep); err != nil {
		t.Fatalf("OnKeyReplicated: %v", err)
	}

	d1 := sink.Decisions()
	d1[0] = ResidencyDecisionEvent{EventID: "tampered"}
	d2 := sink.Decisions()
	if d2[0].EventID != "evt-1" {
		t.Fatalf("Decisions() snapshot was mutated through returned slice: %v", d2[0])
	}

	r1 := sink.Replications()
	r1[0] = KeyReplicatedEvent{EventID: "tampered"}
	r2 := sink.Replications()
	if r2[0].EventID != "evt-k1" {
		t.Fatalf("Replications() snapshot was mutated through returned slice: %v", r2[0])
	}

	d1 = append(d1, ResidencyDecisionEvent{EventID: "extra"})
	_ = d1
	if got := len(sink.Decisions()); got != 1 {
		t.Fatalf("Decisions() length after external append = %d want 1", got)
	}
}

func TestFakeSink_Reset(t *testing.T) {
	t.Parallel()
	ts := sampleTimestamp(t)
	sink := NewFakeSink()
	_ = sink.OnDecision(context.Background(), ResidencyDecisionEvent{
		EventID: "evt-1", TenantID: "tenant-a", Allowed: true, Kind: "ALLOWED",
		Region: "us-east-1", Timestamp: ts,
	})
	_ = sink.OnKeyReplicated(context.Background(), KeyReplicatedEvent{
		EventID: "evt-k1", TenantID: "tenant-a", KeyID: "cmk-abc",
		SourceRegion: "us-east-1", TargetRegion: "eu-central-1", Timestamp: ts,
	})

	sink.Reset()
	if got := len(sink.Decisions()); got != 0 {
		t.Fatalf("Decisions() after Reset = %d want 0", got)
	}
	if got := len(sink.Replications()); got != 0 {
		t.Fatalf("Replications() after Reset = %d want 0", got)
	}
}

func TestFakeSink_RejectsInvalidDecision(t *testing.T) {
	t.Parallel()
	sink := NewFakeSink()
	err := sink.OnDecision(context.Background(), ResidencyDecisionEvent{})
	if err == nil {
		t.Fatalf("OnDecision(zero): want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("OnDecision(zero): want INVALID_QUERY, got %v", err)
	}
	if got := len(sink.Decisions()); got != 0 {
		t.Fatalf("Decisions() = %d want 0 after rejected event", got)
	}
}

func TestFakeSink_RejectsInvalidReplication(t *testing.T) {
	t.Parallel()
	sink := NewFakeSink()
	err := sink.OnKeyReplicated(context.Background(), KeyReplicatedEvent{})
	if err == nil {
		t.Fatalf("OnKeyReplicated(zero): want error")
	}
	var ce *core.Error
	if !errors.As(err, &ce) || ce.Code != core.INVALID_QUERY {
		t.Fatalf("OnKeyReplicated(zero): want INVALID_QUERY, got %v", err)
	}
	if got := len(sink.Replications()); got != 0 {
		t.Fatalf("Replications() = %d want 0 after rejected event", got)
	}
}

func TestFakeSink_Concurrent(t *testing.T) {
	t.Parallel()
	const goroutines = 32
	const perRoutine = 50
	ts := sampleTimestamp(t)
	sink := NewFakeSink()

	var wg sync.WaitGroup
	wg.Add(goroutines * 2)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < perRoutine; i++ {
				ev := ResidencyDecisionEvent{
					EventID:   "evt",
					TenantID:  "tenant-a",
					Allowed:   true,
					Kind:      "ALLOWED",
					Region:    "us-east-1",
					Timestamp: ts,
				}
				if err := sink.OnDecision(context.Background(), ev); err != nil {
					t.Errorf("OnDecision: %v", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < perRoutine; i++ {
				ev := KeyReplicatedEvent{
					EventID:      "evt",
					TenantID:     "tenant-a",
					KeyID:        "cmk",
					SourceRegion: "us-east-1",
					TargetRegion: "eu-central-1",
					Timestamp:    ts,
				}
				if err := sink.OnKeyReplicated(context.Background(), ev); err != nil {
					t.Errorf("OnKeyReplicated: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := len(sink.Decisions()); got != goroutines*perRoutine {
		t.Fatalf("Decisions() length = %d want %d", got, goroutines*perRoutine)
	}
	if got := len(sink.Replications()); got != goroutines*perRoutine {
		t.Fatalf("Replications() length = %d want %d", got, goroutines*perRoutine)
	}
}

var _ Sink = (*FakeSink)(nil)

func hasField(t *testing.T, blob []byte, key string) bool {
	t.Helper()
	var generic map[string]json.RawMessage
	if err := json.Unmarshal(blob, &generic); err != nil {
		t.Fatalf("hasField unmarshal: %v", err)
	}
	_, ok := generic[key]
	return ok
}
