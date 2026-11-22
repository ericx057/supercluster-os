package base

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

func makeResp(body []byte, contentLength int64) *http.Response {
	r := &http.Response{
		StatusCode:    200,
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: contentLength,
		Header:        http.Header{},
	}
	return r
}

type recObs struct{ bytes atomic.Int64 }

func (r *recObs) Record(n int64) { r.bytes.Add(n) }

func TestResponseCap_BufferedBelowThreshold(t *testing.T) {
	c := NewResponseCap(1<<20, 64<<10, nil)
	body, err := c.Apply(makeResp([]byte("hi"), 2))
	if err != nil {
		t.Fatal(err)
	}
	if body.Streamed {
		t.Fatal("must buffer")
	}
	if string(body.Bytes) != "hi" {
		t.Fatalf("bytes=%q", body.Bytes)
	}
}

func TestResponseCap_StreamsAboveThreshold(t *testing.T) {
	c := NewResponseCap(1<<20, 16, nil)
	payload := bytes.Repeat([]byte("x"), 256)
	body, err := c.Apply(makeResp(payload, int64(len(payload))))
	if err != nil {
		t.Fatal(err)
	}
	if !body.Streamed {
		t.Fatal("must stream")
	}
	got, _ := io.ReadAll(body.Stream)
	body.Stream.Close()
	if len(got) != len(payload) {
		t.Fatalf("len=%d", len(got))
	}
}

func TestResponseCap_ContentLengthAboveCap_RejectsBeforeRead(t *testing.T) {
	c := NewResponseCap(1024, 256, nil)
	payload := []byte("does not matter")
	_, err := c.Apply(makeResp(payload, 4096))
	if err == nil || !strings.Contains(err.Error(), "http_response_cap_exceeded") {
		t.Fatalf("err=%v", err)
	}
}

func TestResponseCap_ChunkedExceedsCapDuringRead(t *testing.T) {
	c := NewResponseCap(64, 16, nil)
	payload := bytes.Repeat([]byte("a"), 256)
	body, err := c.Apply(makeResp(payload, -1))
	if err != nil {
		t.Fatal(err)
	}
	if !body.Streamed {
		t.Fatal("expected stream")
	}
	got, rerr := io.ReadAll(body.Stream)
	body.Stream.Close()
	if rerr == nil || !strings.Contains(rerr.Error(), "http_response_cap_exceeded") {
		t.Fatalf("expected cap error, got n=%d err=%v", len(got), rerr)
	}
}

func TestResponseCap_ObserverRecordsBytes(t *testing.T) {
	obs := &recObs{}
	c := NewResponseCap(1<<20, 1<<20, obs.Record)
	payload := []byte("hello world")
	body, err := c.Apply(makeResp(payload, int64(len(payload))))
	if err != nil {
		t.Fatal(err)
	}
	if body.Streamed {
		t.Fatal("buffered path required for this test")
	}
	if obs.bytes.Load() != int64(len(payload)) {
		t.Fatalf("observed=%d want=%d", obs.bytes.Load(), len(payload))
	}
}

func TestResponseCap_StreamConsumed_RecordsObserved(t *testing.T) {
	obs := &recObs{}
	c := NewResponseCap(1<<20, 16, obs.Record)
	payload := bytes.Repeat([]byte("a"), 128)
	body, err := c.Apply(makeResp(payload, int64(len(payload))))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(body.Stream)
	body.Stream.Close()
	if obs.bytes.Load() != int64(len(payload)) {
		t.Fatalf("observed=%d", obs.bytes.Load())
	}
}

func TestResponseCap_NilCap_Disabled(t *testing.T) {
	c := NewResponseCap(0, 1<<20, nil)
	body, err := c.Apply(makeResp([]byte("ok"), 2))
	if err != nil {
		t.Fatal(err)
	}
	if body.Streamed {
		t.Fatal("buffered")
	}
}
