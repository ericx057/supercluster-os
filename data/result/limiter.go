package result

import (
	"context"
	"encoding/base64"
	"encoding/binary"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const cursorLen = 8

type Limiter struct {
	limits LimitsConfig
}

func NewLimiter(limits LimitsConfig) *Limiter {
	return &Limiter{limits: limits.WithDefaults()}
}

func (l *Limiter) Limits() LimitsConfig { return l.limits }

func (l *Limiter) Name() string { return StageNameLimiter }

// PolicyMeta.Limits overrides the constructor limits. Truncation returns partial rows,
// RESULT_TOO_LARGE and a continuation cursor.
func (l *Limiter) Apply(ctx context.Context, in []Row, meta PolicyMeta) ([]Row, StageStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, StageStats{}, err
	}
	limits := l.effective(meta)
	if len(in) == 0 {
		return in, StageStats{}, nil
	}

	var (
		bytesSoFar int64
		out        = make([]Row, 0, len(in))
	)
	for i, row := range in {
		rowBytes := totalRowBytes([]Row{row})
		if int64(i) >= limits.MaxRows || bytesSoFar+rowBytes > limits.MaxBytes {
			cursor := EncodeCursor(int64(i))
			return out, StageStats{Truncated: true, Cursor: cursor}, core.New(core.RESULT_TOO_LARGE, "limiter_cap_exceeded")
		}
		out = append(out, row)
		bytesSoFar += rowBytes
	}
	return out, StageStats{}, nil
}

func (l *Limiter) effective(meta PolicyMeta) LimitsConfig {
	if meta.Limits == (LimitsConfig{}) {
		return l.limits
	}
	eff := l.limits
	if meta.Limits.MaxBytes > 0 {
		eff.MaxBytes = meta.Limits.MaxBytes
	}
	if meta.Limits.MaxRows > 0 {
		eff.MaxRows = meta.Limits.MaxRows
	}
	if meta.Limits.StreamMaxBytes > 0 {
		eff.StreamMaxBytes = meta.Limits.StreamMaxBytes
	}
	if meta.Limits.StreamMaxDuration > 0 {
		eff.StreamMaxDuration = meta.Limits.StreamMaxDuration
	}
	if meta.Limits.StreamIdleTimeout > 0 {
		eff.StreamIdleTimeout = meta.Limits.StreamIdleTimeout
	}
	if meta.Limits.MaxConcurrentStreams > 0 {
		eff.MaxConcurrentStreams = meta.Limits.MaxConcurrentStreams
	}
	return eff
}

// A little-endian int64 row offset in URL-safe base64.
func EncodeCursor(offset int64) string {
	var buf [cursorLen]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(offset))
	return base64.RawURLEncoding.EncodeToString(buf[:])
}

func DecodeCursor(cursor string) (int64, bool) {
	if cursor == "" {
		return 0, false
	}
	buf, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(buf) != cursorLen {
		return 0, false
	}
	return int64(binary.LittleEndian.Uint64(buf)), true
}
