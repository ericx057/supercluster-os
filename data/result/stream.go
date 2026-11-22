package result

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Small on purpose: a larger buffer hides backpressure.
const defaultBufferSize = 8

// Implementations must honour ctx cancellation.
type RowSource interface {
	Next(ctx context.Context) (Row, bool, error)
	Close() error
}

type StreamConfig struct {
	Limits     LimitsConfig
	BufferSize int
}

type streamItem struct {
	row Row
	err error
}

type StreamManager struct {
	cfg StreamConfig

	mu     sync.Mutex
	active map[string]int32
}

func NewStreamManager(cfg StreamConfig) *StreamManager {
	cfg.Limits = cfg.Limits.WithDefaults()
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = defaultBufferSize
	}
	return &StreamManager{cfg: cfg, active: make(map[string]int32)}
}

// The caller must Close the Stream to release the per-tenant slot.
func (m *StreamManager) Open(parentCtx context.Context, tenant string, src RowSource, perRowStages []Stage, meta PolicyMeta) (*Stream, error) {
	m.mu.Lock()
	if int32(m.active[tenant])+1 > m.cfg.Limits.MaxConcurrentStreams {
		m.mu.Unlock()
		return nil, core.New(core.RATE_LIMITED, "stream_concurrency_exceeded")
	}
	m.active[tenant]++
	m.mu.Unlock()

	ctx, cancel := context.WithCancel(parentCtx)
	s := &Stream{
		src:    src,
		stages: perRowStages,
		meta:   meta,
		limits: m.cfg.Limits,
		buf:    make(chan streamItem, m.cfg.BufferSize),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
		release: func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if c := m.active[tenant]; c > 0 {
				m.active[tenant] = c - 1
			}
			if m.active[tenant] == 0 {
				delete(m.active, tenant)
			}
		},
	}
	if m.cfg.Limits.StreamMaxDuration > 0 {
		s.durationTimer = time.AfterFunc(m.cfg.Limits.StreamMaxDuration, s.markDurationExceeded)
	}
	if m.cfg.Limits.StreamIdleTimeout > 0 {
		s.idleTimer = time.AfterFunc(m.cfg.Limits.StreamIdleTimeout, s.markIdleExceeded)
	}
	go s.run()
	return s, nil
}

type Stream struct {
	src     RowSource
	stages  []Stage
	meta    PolicyMeta
	limits  LimitsConfig
	buf     chan streamItem
	ctx     context.Context
	cancel  context.CancelFunc
	done    chan struct{}
	release func()

	durationTimer *time.Timer
	idleTimer     *time.Timer

	mu        sync.Mutex
	stats     StageStats
	terminal  error
	closeOnce sync.Once
	bytesSent int64
}

// A terminal error outranks buffered rows, so an abandoned stream surfaces on the next call.
func (s *Stream) Next(ctx context.Context) (Row, bool, error) {
	if err := s.terminalErr(); err != nil {
		return Row{}, false, err
	}
	if s.idleTimer != nil {
		s.idleTimer.Reset(s.limits.StreamIdleTimeout)
	}
	select {
	case item, ok := <-s.buf:
		if !ok {
			return Row{}, false, s.terminalErr()
		}
		if item.err != nil {
			return Row{}, false, item.err
		}
		return item.row, true, nil
	case <-ctx.Done():
		s.cancel()
		return Row{}, false, ctx.Err()
	}
}

// Idempotent.
func (s *Stream) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		<-s.done
		if s.durationTimer != nil {
			s.durationTimer.Stop()
		}
		if s.idleTimer != nil {
			s.idleTimer.Stop()
		}
		s.release()
	})
	return nil
}

func (s *Stream) Stats() StageStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

func (s *Stream) run() {
	defer close(s.buf)
	defer close(s.done)
	defer func() { _ = s.src.Close() }()

	for {
		if err := s.ctx.Err(); err != nil {
			s.setTerminalIfEmpty(s.translateCtxErr())
			return
		}

		row, ok, err := s.src.Next(s.ctx)
		if err != nil {
			s.setTerminal(err)
			return
		}
		if !ok {
			return
		}

		batch := []Row{row}
		var batchStats StageStats
		dropped := false
		for _, st := range s.stages {
			out, stats, err := st.Apply(s.ctx, batch, s.meta)
			if err != nil {
				s.setTerminal(err)
				return
			}
			batchStats = batchStats.Merge(stats)
			batch = out
			if len(batch) == 0 {
				dropped = true
				break
			}
		}
		s.mu.Lock()
		s.stats = s.stats.Merge(batchStats)
		s.mu.Unlock()
		if dropped {
			continue
		}

		batchBytes := totalRowBytes(batch)
		if s.limits.StreamMaxBytes > 0 && atomic.AddInt64(&s.bytesSent, batchBytes) > s.limits.StreamMaxBytes {
			s.setTerminal(core.New(core.RESULT_TOO_LARGE, "stream_max_bytes_exceeded"))
			return
		}

		select {
		case s.buf <- streamItem{row: batch[0]}:
		case <-s.ctx.Done():
			s.setTerminalIfEmpty(s.translateCtxErr())
			return
		}
	}
}

// Best-effort push so the next Next returns the error rather than EOS.
func (s *Stream) setTerminal(err error) {
	s.mu.Lock()
	if s.terminal == nil {
		s.terminal = err
	}
	// Push the first terminal: a timer's abandonment outranks the ctx error it caused.
	first := s.terminal
	s.mu.Unlock()
	select {
	case s.buf <- streamItem{err: first}:
	default:
	}
}

func (s *Stream) setTerminalIfEmpty(err error) {
	s.mu.Lock()
	if s.terminal == nil {
		s.terminal = err
	}
	s.mu.Unlock()
}

func (s *Stream) terminalErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.terminal
}

// Timers never send on buf: run owns and closes it. cancel makes run exit and
// close buf, which wakes a blocked Next to read the recorded terminal error.
func (s *Stream) markDurationExceeded() {
	s.setTerminalIfEmpty(core.New(core.STREAM_ABANDONED, "stream_max_duration_exceeded"))
	s.cancel()
}

func (s *Stream) markIdleExceeded() {
	s.setTerminalIfEmpty(core.New(core.STREAM_ABANDONED, "stream_idle_timeout_exceeded"))
	s.cancel()
}

// Canceled is forwarded so the consumer's ctx.Err is preserved.
func (s *Stream) translateCtxErr() error {
	switch s.ctx.Err() {
	case context.DeadlineExceeded:
		return core.New(core.STREAM_ABANDONED, "stream_context_deadline")
	}
	if s.terminalErr() != nil {
		return s.terminalErr()
	}
	return s.ctx.Err()
}
