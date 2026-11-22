package federation

import (
	"sync"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// causeRedemptionCeiling is audit-only; the client sees parcelFloorMessage.
const causeRedemptionCeiling = "redemption_ceiling"

// redemptionEntry.expires is the parcel's own sealed Exp, not ParcelTTL, so a
// TTL config change cannot reset a live parcel's counter.
type redemptionEntry struct {
	used    int
	expires time.Time
}

// redemptionLedger counts redemptions per parcel digest, never per wire: two
// Delegate calls yield different wires with one digest.
type redemptionLedger struct {
	mu        sync.Mutex
	now       func() time.Time
	entries   map[string]*redemptionEntry
	lastSweep time.Time
}

func newRedemptionLedger(now func() time.Time) *redemptionLedger {
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &redemptionLedger{now: now, entries: map[string]*redemptionEntry{}, lastSweep: now()}
}

// reserve checks and increments under one lock, so concurrent spends cannot all
// observe used < max. It is a reservation; release returns it.
func (l *redemptionLedger) reserve(digest string, max int, exp time.Time, sweepEvery time.Duration) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now, sweepEvery)
	e := l.entries[digest]
	if e == nil {
		e = &redemptionEntry{expires: exp}
		l.entries[digest] = e
	}
	if e.used >= max {
		return false
	}
	e.used++
	return true
}

// release returns a reservation whose redemption produced no value. A digest
// swept in between is a no-op.
func (l *redemptionLedger) release(digest string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.entries[digest]; e != nil && e.used > 0 {
		e.used--
	}
}

// sweep drops entries past their sealed Exp. Caller holds l.mu. Clock-triggered:
// spend volume is too low for a count trigger to ever fire.
func (l *redemptionLedger) sweep(now time.Time, sweepEvery time.Duration) {
	if now.Sub(l.lastSweep) < sweepEvery {
		return
	}
	l.lastSweep = now
	for k, e := range l.entries {
		if !now.Before(e.expires) {
			delete(l.entries, k)
		}
	}
}

// reserveRedemption returns the audit-only cause and the uniform refusal, or
// ("", nil) to proceed. Gated on A2AEnabled.
func (f *Federator) reserveRedemption(digest string, exp time.Time) (string, error) {
	if !f.bounds.A2AEnabled || f.bounds.A2AMaxRedemptions <= 0 {
		return "", nil
	}
	// The ceiling is already per replica; ParcelTTL is only the sweep interval.
	if !f.redemptions.reserve(digest, f.bounds.A2AMaxRedemptions, exp, f.bounds.ParcelTTL) {
		return causeRedemptionCeiling, core.New(core.PERMISSION_DENIED, parcelFloorMessage)
	}
	return "", nil
}
