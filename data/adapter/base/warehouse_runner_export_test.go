package base

import "time"

func NextIntervalForTest(current, max time.Duration) time.Duration {
	return nextInterval(current, max)
}
