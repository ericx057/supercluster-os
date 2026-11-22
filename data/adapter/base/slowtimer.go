package base

import (
	"context"
	"strconv"
	"time"
)

func emitSlowQuery(
	ctx context.Context,
	obs Observer,
	threshold time.Duration,
	duration time.Duration,
	op string,
	target string,
	source string,
	adapterID string,
) {
	if threshold <= 0 {
		return
	}
	if duration < threshold {
		return
	}
	obs.Log(ctx, LogLevelWarn, "slow_query", map[string]string{
		"adapter_id":   adapterID,
		"operation":    op,
		"target":       target,
		"source":       source,
		"duration_ms":  strconv.FormatInt(duration.Milliseconds(), 10),
		"threshold_ms": strconv.FormatInt(threshold.Milliseconds(), 10),
	})
}
