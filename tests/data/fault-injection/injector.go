package faultinjection

import (
	"errors"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// ActionError skips the inner call, or replaces its result at QueryEnd.
// ActionPanic panics with a fixed sentinel. ActionDelay sleeps, then passes.
// ActionCancel cancels the derived ctx and surfaces QUERY_TIMEOUT.
type Action int

// Integer values are wire-stable for YAML scenarios.
const (
	ActionUnspecified Action = 0
	ActionPass        Action = 1
	ActionError       Action = 2
	ActionPanic       Action = 3
	ActionDelay       Action = 4
	ActionCancel      Action = 5
)

var ErrInvalidAction = errors.New("faultinjection: invalid action")

var actionNames = map[Action]string{
	ActionUnspecified: "unspecified",
	ActionPass:        "pass",
	ActionError:       "error",
	ActionPanic:       "panic",
	ActionDelay:       "delay",
	ActionCancel:      "cancel",
}

// Excludes ActionUnspecified so scenarios cannot resolve to the zero value.
var actionByName = func() map[string]Action {
	m := make(map[string]Action, len(actionNames))
	for a, n := range actionNames {
		if a == ActionUnspecified {
			continue
		}
		m[n] = a
	}
	return m
}()

// Unknown values render as "unspecified".
func (a Action) String() string {
	if name, ok := actionNames[a]; ok {
		return name
	}
	return "unspecified"
}

func ParseAction(s string) (Action, error) {
	if a, ok := actionByName[s]; ok {
		return a, nil
	}
	return ActionUnspecified, fmt.Errorf("%w: %q", ErrInvalidAction, s)
}

// Injectors on one seam exhaust in order, which encodes "fail first, then
// succeed" scenarios.
type Injector struct {
	Action Action

	Code core.ErrorCode

	// Must be a static identifier, never row data.
	Message string

	Delay time.Duration

	// A positive fire budget, or -1 for unbounded; 0 is invalid.
	Times int
}

// No value field by design: SeamInfo must never carry row data.
type SeamInfo struct {
	Point SeamPoint

	AdapterID core.AdapterID

	ConnectionID string

	Operation string

	Target string
}
