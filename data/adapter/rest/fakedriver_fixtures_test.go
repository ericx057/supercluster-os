package rest

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type fakeResponse struct {
	Status  int
	Body    []byte
	Headers http.Header
	Delay   time.Duration
	Err     error
}

type dynamicStub func(*http.Request) fakeResponse

type fakeDriver struct {
	mu       sync.Mutex
	stubs    map[string]fakeResponse
	dynamic  map[string]dynamicStub
	last     *http.Request
	attempts atomic.Int32
}

func newFakeDriver() *fakeDriver {
	return &fakeDriver{
		stubs:   make(map[string]fakeResponse),
		dynamic: make(map[string]dynamicStub),
	}
}

func (d *fakeDriver) handle(method, url string, resp fakeResponse) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stubs[method+" "+url] = resp
}

func (d *fakeDriver) handleFunc(method, url string, fn dynamicStub) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.dynamic[method+" "+url] = fn
}

func (d *fakeDriver) Do(ctx context.Context, req *http.Request) (*http.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.attempts.Add(1)
	d.mu.Lock()
	d.last = req.Clone(req.Context())
	key := req.Method + " " + req.URL.String()
	stub, hasStatic := d.stubs[key]
	dyn, hasDyn := d.dynamic[key]
	d.mu.Unlock()

	if hasDyn {
		stub = dyn(req)
	} else if !hasStatic {
		return makeResponse(req, fakeResponse{Status: http.StatusNotFound, Body: []byte("not_found")}), nil
	}

	if stub.Delay > 0 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(stub.Delay):
		}
	}
	if stub.Err != nil {
		return nil, stub.Err
	}
	return makeResponse(req, stub), nil
}

func (d *fakeDriver) LastRequest() *http.Request {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.last
}

func (d *fakeDriver) Attempts() int32 { return d.attempts.Load() }

func makeResponse(req *http.Request, fr fakeResponse) *http.Response {
	body := fr.Body
	if body == nil {
		body = []byte{}
	}
	h := fr.Headers.Clone()
	if h == nil {
		h = http.Header{}
	}
	return &http.Response{
		Status:        http.StatusText(fr.Status),
		StatusCode:    fr.Status,
		Proto:         "HTTP/1.1",
		Header:        h,
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}
