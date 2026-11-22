package base

import (
	"context"
	"errors"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Budget: zero means no cap on that axis.
type Budget struct {
	// CPUMillis is the soft CPU budget in milliseconds.
	CPUMillis int64
	// MemBytes is the resident memory cap in bytes.
	MemBytes int64
	// WallTime: the sandbox cancels ctx on expiry.
	WallTime time.Duration
}

var ErrBudgetExceeded = errors.New("base: budget exceeded")

type Sandbox interface {
	// Run must return ErrBudgetExceeded when it terminates fn for budget reasons.
	Run(ctx context.Context, budget Budget, fn func(ctx context.Context) error) error
}

type LogLevel int

const (
	LogLevelDebug LogLevel = iota
	LogLevelInfo
	LogLevelWarn
	LogLevelError
)

func (l LogLevel) String() string {
	switch l {
	case LogLevelDebug:
		return "debug"
	case LogLevelInfo:
		return "info"
	case LogLevelWarn:
		return "warn"
	case LogLevelError:
		return "error"
	default:
		return "unknown"
	}
}

type OpPhase int

const (
	OpPhaseStart OpPhase = iota
	OpPhaseEnd
)

func (p OpPhase) String() string {
	switch p {
	case OpPhaseStart:
		return "start"
	case OpPhaseEnd:
		return "end"
	default:
		return "unknown"
	}
}

// OpInfo Attrs hold metadata only, never row values or schema content.
type OpInfo struct {
	Phase     OpPhase
	AdapterID string
	Operation string
	Source    string
	Duration  time.Duration
	Code      core.ErrorCode
	Attrs     map[string]string
}

type SpanCloser interface {
	Close()
}

type SpanCloserFunc func()

func (f SpanCloserFunc) Close() { f() }

// Observer implementations must be goroutine-safe and accept a nil attrs map.
type Observer interface {
	RecordOp(ctx context.Context, op OpInfo)

	StartSpan(ctx context.Context, name string, attrs map[string]string) (context.Context, SpanCloser)

	// Log: callers must not pass row values or schema content.
	Log(ctx context.Context, level LogLevel, msg string, attrs map[string]string)
}

// Evictor implementations must be goroutine-safe and idempotent.
type Evictor interface {
	Evict(connectionID string)
}

type noopEvictor struct{}

func (noopEvictor) Evict(string) {}
