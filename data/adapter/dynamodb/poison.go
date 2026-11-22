package dynamodb

import (
	"errors"
	"strings"
	"sync"
)

// High enough to ignore one flaky RPC, low enough to evict a dead endpoint within seconds.
const poisonThresholdDefault = 5

type dynamoPoison struct {
	mu        sync.Mutex
	threshold int
	count     int
	tripped   bool
}

func newDynamoPoison(threshold int) *dynamoPoison {
	if threshold <= 0 {
		threshold = poisonThresholdDefault
	}
	return &dynamoPoison{threshold: threshold}
}

// Returns true once per streak, when the count reaches the threshold.
// nil and non-poison errors reset the streak.
func (p *dynamoPoison) Observe(err error) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		p.count = 0
		p.tripped = false
		return false
	}
	if !classifyDynamoPoison(err) {
		// Errors caused by the caller's payload must not poison the pool.
		p.count = 0
		p.tripped = false
		return false
	}
	p.count++
	if p.count >= p.threshold && !p.tripped {
		p.tripped = true
		return true
	}
	return false
}

func (p *dynamoPoison) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.count = 0
	p.tripped = false
}

// Errs toward eviction: a needless one costs a reconnect, a missed one serves poisoned state.
func classifyDynamoPoison(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, hint := range poisonSubstrings {
		if strings.Contains(msg, hint) {
			return true
		}
	}
	for _, sentinel := range poisonSentinels {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

var poisonSubstrings = []string{
	"use of closed network connection",
	"i/o timeout",
	"endpoint unreachable",
	"connection refused",
	"connection reset",
	"no such host",
	"broken pipe",
	"network is unreachable",
}

var poisonSentinels = []error{}
