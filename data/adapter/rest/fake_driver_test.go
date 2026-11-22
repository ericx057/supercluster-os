package rest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newReq(t *testing.T, method, url string, body io.Reader) *http.Request {
	t.Helper()
	r, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestFakeDriver_Do_RoundTrips_Request(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/v1/foo", fakeResponse{
		Status: 200,
		Body:   []byte("hello"),
	})
	req := newReq(t, "GET", "https://api.example.test/v1/foo", nil)
	resp, err := fd.Do(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	got, _ := io.ReadAll(resp.Body)
	if string(got) != "hello" {
		t.Fatalf("body=%q", got)
	}
	last := fd.LastRequest()
	if last == nil || last.Method != "GET" || last.URL.Path != "/v1/foo" {
		t.Fatalf("last=%+v", last)
	}
}

func TestFakeDriver_Do_ReturnsConfiguredError(t *testing.T) {
	fd := newFakeDriver()
	boom := errors.New("transport down")
	fd.handle("GET", "https://api.example.test/v1/bad", fakeResponse{Err: boom})
	resp, err := fd.Do(context.Background(), newReq(t, "GET", "https://api.example.test/v1/bad", nil))
	if !errors.Is(err, boom) {
		t.Fatalf("err=%v", err)
	}
	if resp != nil {
		t.Fatal("resp must be nil on error")
	}
}

func TestFakeDriver_Do_ReturnsStatusCode(t *testing.T) {
	fd := newFakeDriver()
	for _, code := range []int{201, 204, 400, 404, 429, 503} {
		fd.handle("GET", "https://api.example.test/s/"+strconv.Itoa(code), fakeResponse{Status: code})
		resp, err := fd.Do(context.Background(), newReq(t, "GET", "https://api.example.test/s/"+strconv.Itoa(code), nil))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != code {
			t.Fatalf("got %d want %d", resp.StatusCode, code)
		}
		resp.Body.Close()
	}
}

func TestFakeDriver_Do_RespectsContextCancel(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/slow", fakeResponse{
		Status: 200,
		Body:   []byte("slow"),
		Delay:  50 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := fd.Do(ctx, newReq(t, "GET", "https://api.example.test/slow", nil))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
}

func TestFakeDriver_Do_PreservesHeaders(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/h", fakeResponse{Status: 200, Body: []byte("ok")})
	req := newReq(t, "GET", "https://api.example.test/h", nil)
	req.Header.Set("X-Trace-Id", "trace-xyz")
	req.Header.Set("Authorization", "Bearer tk")
	if _, err := fd.Do(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	last := fd.LastRequest()
	if last.Header.Get("X-Trace-Id") != "trace-xyz" {
		t.Fatalf("trace header lost")
	}
	if last.Header.Get("Authorization") != "Bearer tk" {
		t.Fatalf("auth header lost")
	}
}

func TestFakeDriver_Do_StreamsBody(t *testing.T) {
	fd := newFakeDriver()
	body := bytes.Repeat([]byte("x"), 1<<16)
	fd.handle("GET", "https://api.example.test/big", fakeResponse{Status: 200, Body: body})
	resp, err := fd.Do(context.Background(), newReq(t, "GET", "https://api.example.test/big", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var n int
	buf := make([]byte, 4096)
	for {
		r, rerr := resp.Body.Read(buf)
		n += r
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatal(rerr)
		}
	}
	if n != len(body) {
		t.Fatalf("read %d want %d", n, len(body))
	}
}

func TestFakeDriver_Do_RecordsAttemptCount(t *testing.T) {
	fd := newFakeDriver()
	fd.handle("GET", "https://api.example.test/c", fakeResponse{Status: 200, Body: []byte("ok")})
	for i := 0; i < 4; i++ {
		resp, err := fd.Do(context.Background(), newReq(t, "GET", "https://api.example.test/c", nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	if got := fd.Attempts(); got != 4 {
		t.Fatalf("attempts=%d", got)
	}
}

func TestFakeDriver_Do_NoMatchReturns404(t *testing.T) {
	fd := newFakeDriver()
	resp, err := fd.Do(context.Background(), newReq(t, "GET", "https://api.example.test/missing", nil))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 404 {
		t.Fatalf("status=%d, expected default 404", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestFakeDriver_Do_HandlerFuncWins(t *testing.T) {
	fd := newFakeDriver()
	var calls atomic.Int32
	fd.handleFunc("POST", "https://api.example.test/oauth/token", func(_ *http.Request) fakeResponse {
		calls.Add(1)
		return fakeResponse{Status: 200, Body: []byte(`{"access_token":"abc","expires_in":3600}`)}
	})
	req := newReq(t, "POST", "https://api.example.test/oauth/token", strings.NewReader("grant_type=client_credentials"))
	resp, err := fd.Do(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if calls.Load() != 1 {
		t.Fatalf("calls=%d", calls.Load())
	}
}
