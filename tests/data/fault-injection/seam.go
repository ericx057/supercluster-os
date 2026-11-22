package faultinjection

import (
	"errors"
	"fmt"
)

type SeamPoint int

// Integer values are wire-stable; YAML scenarios use the String form.
// SeamQueryStart and SeamQueryEnd apply to both Query and Mutate.
const (
	SeamUnspecified  SeamPoint = 0
	SeamConnect      SeamPoint = 1
	SeamQueryStart   SeamPoint = 2
	SeamQueryMid     SeamPoint = 3
	SeamQueryEnd     SeamPoint = 4
	SeamCancellation SeamPoint = 5
	SeamClose        SeamPoint = 6
)

var ErrInvalidSeam = errors.New("faultinjection: invalid seam point")

var seamNames = map[SeamPoint]string{
	SeamUnspecified:  "unspecified",
	SeamConnect:      "connect",
	SeamQueryStart:   "query-start",
	SeamQueryMid:     "query-mid",
	SeamQueryEnd:     "query-end",
	SeamCancellation: "cancellation",
	SeamClose:        "close",
}

var seamByName = func() map[string]SeamPoint {
	m := make(map[string]SeamPoint, len(seamNames))
	for p, n := range seamNames {
		// Unspecified renders via String but cannot be parsed from YAML.
		if p == SeamUnspecified {
			continue
		}
		m[n] = p
	}
	return m
}()

// Unknown values render as "unspecified".
func (s SeamPoint) String() string {
	if name, ok := seamNames[s]; ok {
		return name
	}
	return "unspecified"
}

func ParseSeamPoint(s string) (SeamPoint, error) {
	if p, ok := seamByName[s]; ok {
		return p, nil
	}
	return SeamUnspecified, fmt.Errorf("%w: %q", ErrInvalidSeam, s)
}
