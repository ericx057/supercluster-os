package policy

import (
	"time"
)

const defaultDryRunSampleSize = 5

type AuditRecord struct {
	TS         time.Time
	Caller     Caller
	Op         Operation
	OldOutcome Outcome
}

// NewlyDenied counts allow-ish to deny-ish flips and NewlyAllowed the reverse;
// samples hold at most sampleSize records.
type DryRunReport struct {
	Considered     int
	NewlyDenied    int
	NewlyAllowed   int
	SampleNewDeny  []AuditRecord
	SampleNewAllow []AuditRecord
}

type dryRunConfig struct {
	maxHistory int
	sampleSize int
}

type DryRunOption func(*dryRunConfig)

// WithMaxHistory keeps the n most recent records, taken from the slice tail.
func WithMaxHistory(n int) DryRunOption {
	return func(c *dryRunConfig) {
		if n > 0 {
			c.maxHistory = n
		}
	}
}

func WithSampleSize(n int) DryRunOption {
	return func(c *dryRunConfig) {
		if n > 0 {
			c.sampleSize = n
		}
	}
}

type Evaluator func(p Policy, op Operation, caller Caller) Outcome

func DryRun(p Policy, history []AuditRecord, eval Evaluator, opts ...DryRunOption) DryRunReport {
	// A nil evaluator returns a zero report rather than panicking.
	if eval == nil {
		return DryRunReport{}
	}
	cfg := dryRunConfig{
		maxHistory: 0,
		sampleSize: defaultDryRunSampleSize,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	considered := history
	if cfg.maxHistory > 0 && len(history) > cfg.maxHistory {
		considered = history[len(history)-cfg.maxHistory:]
	}

	var rep DryRunReport
	rep.Considered = len(considered)
	for _, rec := range considered {
		newOutcome := eval(p, rec.Op, rec.Caller)
		oldAllow := outcomeIsAllowish(rec.OldOutcome)
		newAllow := outcomeIsAllowish(newOutcome)
		switch {
		case oldAllow && !newAllow:
			rep.NewlyDenied++
			if len(rep.SampleNewDeny) < cfg.sampleSize {
				rep.SampleNewDeny = append(rep.SampleNewDeny, rec)
			}
		case !oldAllow && newAllow:
			rep.NewlyAllowed++
			if len(rep.SampleNewAllow) < cfg.sampleSize {
				rep.SampleNewAllow = append(rep.SampleNewAllow, rec)
			}
		}
	}
	return rep
}

// Only allow and allow-with-redaction count as allow-ish.
func outcomeIsAllowish(o Outcome) bool {
	switch o {
	case OutcomeAllow, OutcomeAllowWithRedaction:
		return true
	default:
		return false
	}
}
