package audit

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestFileSink_AppendReadBack_PreservesOrderAndFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	ts := time.Unix(0, 1234567890).UTC()
	envs := []Envelope{
		{Topic: TopicDataDenied, Tenant: "acme", Payload: []byte("no_write_grant orders"), Timestamp: ts, AgentID: "a1", ParentWorkflow: "wf1", MAC: []byte{0xDE, 0xAD}},
		{Topic: TopicAgentEffect, Tenant: "acme", Payload: []byte("apply x"), Timestamp: ts},
		{Topic: TopicDataResult, Tenant: "other", Payload: []byte("hash"), Timestamp: ts},
	}
	for _, e := range envs {
		if err := fs.Append(context.Background(), e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	got, err := ReadAll(path)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("want 3 records, got %d", len(got))
	}
	if got[0].Topic != TopicDataDenied || got[0].Tenant != "acme" ||
		string(got[0].Payload) != "no_write_grant orders" ||
		got[0].AgentID != "a1" || got[0].ParentWorkflow != "wf1" ||
		string(got[0].MAC) != string([]byte{0xDE, 0xAD}) ||
		!got[0].Timestamp.Equal(ts) {
		t.Fatalf("record 0 round-trip mismatch: %+v", got[0])
	}
	acme, err := ByTenant(path, "acme")
	if err != nil || len(acme) != 2 {
		t.Fatalf("ByTenant(acme): want 2, got %d (err %v)", len(acme), err)
	}
}

func TestFileSink_ConcurrentAppend_NoRace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "race.log")
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	defer fs.Close()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_ = fs.Append(context.Background(), Envelope{Topic: TopicDataResult, Tenant: "t", Payload: []byte{byte(i)}, Timestamp: time.Unix(0, int64(i)).UTC()})
		}(i)
	}
	wg.Wait()
	got, err := ReadAll(path)
	if err != nil || len(got) != 50 {
		t.Fatalf("want 50 durable records, got %d (err %v)", len(got), err)
	}
}

func TestFileSink_CrashSim_AckedRecordsSurvive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crash.log")
	fs, _ := NewFileSink(path)
	for i := 0; i < 5; i++ {
		if err := fs.Append(context.Background(), Envelope{Topic: TopicAgentEffect, Tenant: "t", Payload: []byte{byte(i)}, Timestamp: time.Unix(0, int64(i)).UTC()}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	fs = nil
	got, err := ReadAll(path)
	if err != nil || len(got) != 5 {
		t.Fatalf("acked records lost after crash: got %d (err %v)", len(got), err)
	}
}

func TestFileSink_ReadAll_TornTail_ReturnsValidPrefix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "torn.log")
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	ts := time.Unix(0, 42).UTC()
	valid := []Envelope{
		{Topic: TopicDataResult, Tenant: "acme", Payload: []byte("first"), Timestamp: ts},
		{Topic: TopicDataResult, Tenant: "acme", Payload: []byte("second"), Timestamp: ts},
	}
	for _, e := range valid {
		if err := fs.Append(context.Background(), e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open for torn append: %v", err)
	}
	var frame [8]byte
	binary.LittleEndian.PutUint64(frame[:], 20)
	if _, err := raw.Write(frame[:]); err != nil {
		t.Fatalf("write torn frame header: %v", err)
	}
	if _, err := raw.Write([]byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("write torn body: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close torn append: %v", err)
	}

	got, err := ReadAll(path)
	if err != nil {
		t.Fatalf("ReadAll: unexpected error on torn tail: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 valid records recovered from torn tail, got %d", len(got))
	}
	if string(got[0].Payload) != "first" || string(got[1].Payload) != "second" {
		t.Fatalf("recovered records mismatch: %+v", got)
	}
}

func TestFileSink_ReadAll_CorruptLength_ReturnsValidPrefixNoPanic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.log")
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	ts := time.Unix(0, 42).UTC()
	valid := []Envelope{
		{Topic: TopicDataResult, Tenant: "acme", Payload: []byte("first"), Timestamp: ts},
		{Topic: TopicDataResult, Tenant: "acme", Payload: []byte("second"), Timestamp: ts},
	}
	for _, e := range valid {
		if err := fs.Append(context.Background(), e); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := fs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open for corrupt append: %v", err)
	}
	var frame [8]byte
	binary.LittleEndian.PutUint64(frame[:], 1<<60)
	if _, err := raw.Write(frame[:]); err != nil {
		t.Fatalf("write corrupt frame header: %v", err)
	}
	if _, err := raw.Write([]byte{1, 2, 3, 4}); err != nil {
		t.Fatalf("write trailing bytes: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close corrupt append: %v", err)
	}

	got, err := ReadAll(path)
	if err != nil {
		t.Fatalf("ReadAll: unexpected error on corrupt length: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 valid records recovered before corrupt length, got %d", len(got))
	}
	if string(got[0].Payload) != "first" || string(got[1].Payload) != "second" {
		t.Fatalf("recovered records mismatch: %+v", got)
	}
}
