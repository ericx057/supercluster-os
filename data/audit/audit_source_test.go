package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var _ SourceWriter = (*chainWriter)(nil)

func sampleSourceRegistered() SourceRegisteredEvent {
	return SourceRegisteredEvent{
		EventID:     "01HXAA000000000000000000RG",
		TenantID:    "tenant-a",
		OperatorID:  "op-1",
		SourceID:    "src-1",
		AdapterID:   core.AdapterID("conformance-noop"),
		DisplayName: "Test Source",
		Sensitivity: "internal",
		Region:      "us-east-1",
		Timestamp:   time.Date(2026, 5, 11, 0, 0, 0, 0, time.UTC),
	}
}

func sampleSourceUpdated() SourceUpdatedEvent {
	return SourceUpdatedEvent{
		EventID:       "01HXAA000000000000000000UP",
		TenantID:      "tenant-a",
		OperatorID:    "op-1",
		SourceID:      "src-1",
		AdapterID:     core.AdapterID("conformance-noop"),
		ChangedFields: []string{"display_name"},
		Timestamp:     time.Date(2026, 5, 11, 0, 1, 0, 0, time.UTC),
	}
}

func sampleSourceRemoved() SourceRemovedEvent {
	return SourceRemovedEvent{
		EventID:    "01HXAA000000000000000000RM",
		TenantID:   "tenant-a",
		OperatorID: "op-1",
		SourceID:   "src-1",
		AdapterID:  core.AdapterID("conformance-noop"),
		Reason:     "decommission",
		Timestamp:  time.Date(2026, 5, 11, 0, 2, 0, 0, time.UTC),
	}
}

func TestSourceEvents_AreJSONMarshalable(t *testing.T) {
	t.Parallel()

	t.Run("SourceRegistered", func(t *testing.T) {
		t.Parallel()
		in := sampleSourceRegistered()
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out SourceRegisteredEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})

	t.Run("SourceUpdated", func(t *testing.T) {
		t.Parallel()
		in := sampleSourceUpdated()
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out SourceUpdatedEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})

	t.Run("SourceRemoved", func(t *testing.T) {
		t.Parallel()
		in := sampleSourceRemoved()
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var out SourceRemovedEvent
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if !reflect.DeepEqual(in, out) {
			t.Fatalf("round-trip mismatch:\n in=%#v\nout=%#v", in, out)
		}
	})
}

func TestSourceEvents_NoAnyOrByteFields(t *testing.T) {
	t.Parallel()
	types := []reflect.Type{
		reflect.TypeOf(SourceRegisteredEvent{}),
		reflect.TypeOf(SourceUpdatedEvent{}),
		reflect.TypeOf(SourceRemovedEvent{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			switch {
			case f.Type.Kind() == reflect.Interface:
				t.Errorf("%s.%s: interface field allows arbitrary value leak", typ.Name(), f.Name)
			case f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8:
				t.Errorf("%s.%s: []byte field allows raw payload leak", typ.Name(), f.Name)
			}
		}
	}
}

func TestSourceEvents_AllFieldsHaveJSONTag(t *testing.T) {
	t.Parallel()
	types := []reflect.Type{
		reflect.TypeOf(SourceRegisteredEvent{}),
		reflect.TypeOf(SourceUpdatedEvent{}),
		reflect.TypeOf(SourceRemovedEvent{}),
	}
	for _, typ := range types {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			if f.Tag.Get("json") == "" {
				t.Errorf("%s.%s: missing json tag", typ.Name(), f.Name)
			}
		}
	}
}

func TestWriter_WriteSourceRegisteredEmitsEnvelope(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink)
	srcWriter, ok := w.(SourceWriter)
	if !ok {
		t.Fatalf("chainWriter does not satisfy SourceWriter")
	}
	if err := srcWriter.WriteSourceRegistered(context.Background(), sampleSourceRegistered()); err != nil {
		t.Fatalf("WriteSourceRegistered: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	if envs[0].Topic != TopicSourceRegistered {
		t.Fatalf("topic = %q want %q", envs[0].Topic, TopicSourceRegistered)
	}
	if envs[0].Tenant != "tenant-a" {
		t.Fatalf("tenant = %q want tenant-a", envs[0].Tenant)
	}
}

func TestWriter_WriteSourceUpdatedEmitsEnvelope(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink).(SourceWriter)
	if err := w.WriteSourceUpdated(context.Background(), sampleSourceUpdated()); err != nil {
		t.Fatalf("WriteSourceUpdated: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	if envs[0].Topic != TopicSourceUpdated {
		t.Fatalf("topic = %q want %q", envs[0].Topic, TopicSourceUpdated)
	}
}

func TestWriter_WriteSourceRemovedEmitsEnvelope(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink).(SourceWriter)
	if err := w.WriteSourceRemoved(context.Background(), sampleSourceRemoved()); err != nil {
		t.Fatalf("WriteSourceRemoved: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	if envs[0].Topic != TopicSourceRemoved {
		t.Fatalf("topic = %q want %q", envs[0].Topic, TopicSourceRemoved)
	}
}

func TestWriter_SourceScannerFailureShortCircuits(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink).(SourceWriter)
	bad := sampleSourceRegistered()
	bad.DisplayName = canaryEmail
	err := w.WriteSourceRegistered(context.Background(), bad)
	if err == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("err = %T want *core.Error", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("err code = %v want INTERNAL_ERROR", ce.Code)
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Fatalf("expected 0 appends on scanner failure, got %d", len(envs))
	}
}

func TestWriter_SourceUpdatedScannerFailure(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	w := newTestWriter(sink).(SourceWriter)
	bad := sampleSourceUpdated()
	bad.ChangedFields = []string{canaryEmail}
	err := w.WriteSourceUpdated(context.Background(), bad)
	if err == nil {
		t.Fatal("expected scanner rejection, got nil")
	}
	if envs := sink.snapshot(); len(envs) != 0 {
		t.Fatalf("expected 0 appends, got %d", len(envs))
	}
}

func TestWriter_SourceEncryptorIntegration(t *testing.T) {
	t.Parallel()
	sink := &stubSink{}
	enc, err := newCipherEncryptor(deterministicMEK())
	if err != nil {
		t.Fatalf("newCipherEncryptor: %v", err)
	}
	w := NewChainWriter(sink, NewContentScanner(), enc).(SourceWriter)
	if err := w.WriteSourceRegistered(context.Background(), sampleSourceRegistered()); err != nil {
		t.Fatalf("WriteSourceRegistered: %v", err)
	}
	envs := sink.snapshot()
	if len(envs) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(envs))
	}
	pay := envs[0].Payload
	if len(pay) == 0 {
		t.Fatal("ciphertext was empty")
	}
	for _, needle := range []string{
		"01HXAA000000000000000000RG",
		"op-1",
		"src-1",
		"Test Source",
	} {
		if bytes.Contains(pay, []byte(needle)) {
			t.Errorf("ciphertext contains plaintext substring %q", needle)
		}
	}
	if len(envs[0].WrappedDEK) == 0 {
		t.Fatal("cipher writer produced no wrapped DEK")
	}
}
