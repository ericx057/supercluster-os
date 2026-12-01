package ingest

import (
	"context"
	"time"
)

// RunSync syncs at start, on every tick and on every signal; the tick catches webhooks missed
// while down. interval must be > 0; signals and onErr may be nil.
func RunSync(ctx context.Context, ing *Ingestor, interval time.Duration, signals <-chan struct{}, onErr func(error)) {
	if interval <= 0 {
		return
	}
	sync := func() {
		if err := ing.Sync(ctx); err != nil && ctx.Err() == nil && onErr != nil {
			onErr(err)
		}
	}
	sync()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sync()
		case _, ok := <-signals:
			if !ok {
				signals = nil
				continue
			}
			sync()
		}
	}
}
