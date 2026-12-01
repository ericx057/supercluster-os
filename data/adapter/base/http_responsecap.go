package base

import (
	"errors"
	"io"
	"net/http"
	"sync"
)

const (
	uncappedBufferLimit  = 1 << 30
	minInitialBufferSize = 64
	readChunkSize        = 4096
)

type BytesObserver func(n int64)

// Body is the result of ResponseCap.Apply. Exactly one of Bytes / Stream
// is populated; Streamed is the discriminant.
type Body struct {
	Bytes    []byte
	Stream   io.ReadCloser
	Streamed bool
}

type ResponseCap struct {
	maxBytes        int64
	streamThreshold int64
	observer        BytesObserver
}

// NewResponseCap builds a cap. capBytes <= 0 disables the cap.
func NewResponseCap(capBytes, streamThreshold int64, obs BytesObserver) *ResponseCap {
	return &ResponseCap{maxBytes: capBytes, streamThreshold: streamThreshold, observer: obs}
}

// Apply consumes and replaces resp.Body; callers must not touch it afterwards.
func (c *ResponseCap) Apply(resp *http.Response) (Body, error) {
	if c.maxBytes > 0 && resp.ContentLength > c.maxBytes {
		_ = resp.Body.Close()
		return Body{}, errors.New("http_response_cap_exceeded")
	}
	stream := false
	if resp.ContentLength < 0 {
		stream = true
	} else if c.streamThreshold > 0 && resp.ContentLength > c.streamThreshold {
		stream = true
	}
	if !stream {
		limit := c.maxBytes
		if limit <= 0 {
			limit = uncappedBufferLimit
		}
		initCap := max64(resp.ContentLength, minInitialBufferSize)
		if initCap > limit {
			initCap = limit
		}
		const maxInitialPrealloc = 64 << 10
		if initCap > maxInitialPrealloc {
			initCap = maxInitialPrealloc
		}
		buf := make([]byte, 0, initCap)
		r := io.LimitReader(resp.Body, limit+1)
		var p [readChunkSize]byte
		for {
			n, err := r.Read(p[:])
			if n > 0 {
				buf = append(buf, p[:n]...)
			}
			if int64(len(buf)) > limit {
				_ = resp.Body.Close()
				return Body{}, errors.New("http_response_cap_exceeded")
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = resp.Body.Close()
				return Body{}, err
			}
		}
		_ = resp.Body.Close()
		if c.observer != nil {
			c.observer(int64(len(buf)))
		}
		return Body{Bytes: buf, Streamed: false}, nil
	}
	return Body{Stream: &capReader{under: resp.Body, cap: c.maxBytes, observer: c.observer}, Streamed: true}, nil
}

type capReader struct {
	under    io.ReadCloser
	cap      int64
	observer BytesObserver
	mu       sync.Mutex
	read     int64
	emitted  bool
}

func (r *capReader) Read(p []byte) (int, error) {
	n, err := r.under.Read(p)
	r.mu.Lock()
	r.read += int64(n)
	exceeded := r.cap > 0 && r.read > r.cap
	r.mu.Unlock()
	if exceeded {
		_ = r.under.Close()
		return n, errors.New("http_response_cap_exceeded")
	}
	if err == io.EOF {
		r.emitObserved()
	}
	return n, err
}

func (r *capReader) Close() error {
	r.emitObserved()
	return r.under.Close()
}

func (r *capReader) emitObserved() {
	r.mu.Lock()
	if r.emitted {
		r.mu.Unlock()
		return
	}
	r.emitted = true
	read := r.read
	r.mu.Unlock()
	if r.observer != nil {
		r.observer(read)
	}
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
