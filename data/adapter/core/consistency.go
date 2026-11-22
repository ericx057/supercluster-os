package core

import (
	"fmt"
	"sort"
)

// The zero value is Unspecified so a forgotten ConsistencyModel is detectable.
type ConsistencyModel int

const (
	// ConsistencyUnspecified is rejected at registration.
	ConsistencyUnspecified ConsistencyModel = iota
	ConsistencyLinearizable
	ConsistencyStrong
	ConsistencySnapshot
	ConsistencyRepeatableRead
	ConsistencyReadCommitted
	ConsistencyBoundedStaleness
	ConsistencyReadAfterWrite
	// ConsistencyEventual: same-session read-after-write is refused unless the agent passes accept_eventual=true.
	ConsistencyEventual
)

var consistencyNames = map[ConsistencyModel]string{
	ConsistencyUnspecified:      "UNSPECIFIED",
	ConsistencyLinearizable:     "LINEARIZABLE",
	ConsistencyStrong:           "STRONG",
	ConsistencySnapshot:         "SNAPSHOT",
	ConsistencyRepeatableRead:   "REPEATABLE_READ",
	ConsistencyReadCommitted:    "READ_COMMITTED",
	ConsistencyBoundedStaleness: "BOUNDED_STALENESS",
	ConsistencyReadAfterWrite:   "READ_AFTER_WRITE",
	ConsistencyEventual:         "EVENTUAL",
}

func (c ConsistencyModel) String() string {
	if name, ok := consistencyNames[c]; ok {
		return name
	}
	return "UNSPECIFIED"
}

// ParseConsistency errors on an unknown label rather than silently downgrading.
func ParseConsistency(s string) (ConsistencyModel, error) {
	for c, name := range consistencyNames {
		if name == s {
			return c, nil
		}
	}
	return ConsistencyUnspecified, fmt.Errorf("core: unknown ConsistencyModel %q", s)
}

func AllConsistencyModels() []ConsistencyModel {
	out := make([]ConsistencyModel, 0, len(consistencyNames))
	for c := range consistencyNames {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
