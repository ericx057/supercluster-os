package faultinjection

import (
	"bytes"
	"fmt"
	"io"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"gopkg.in/yaml.v3"
)

type Scenario struct {
	Name string

	Description string

	Steps []Step
}

type Step struct {
	Seam SeamPoint

	Action Action

	ErrorCode core.ErrorCode

	Message string

	DelayMs int64

	Times int
}

func (s Step) toInjector() Injector {
	return Injector{
		Action:  s.Action,
		Code:    s.ErrorCode,
		Message: s.Message,
		Delay:   time.Duration(s.DelayMs) * time.Millisecond,
		Times:   s.Times,
	}
}

type yamlScenario struct {
	Name        string     `yaml:"name"`
	Description string     `yaml:"description"`
	Steps       []yamlStep `yaml:"steps"`
}

// String-typed so validation errors wrap the sentinels instead of an opaque
// unmarshal error.
type yamlStep struct {
	Seam      string `yaml:"seam"`
	Action    string `yaml:"action"`
	ErrorCode string `yaml:"error_code"`
	Message   string `yaml:"message"`
	DelayMs   int64  `yaml:"delay_ms"`
	Times     int    `yaml:"times"`
}

// LoadScenario decodes strictly, so unknown keys fail; bad seams and actions
// wrap ErrInvalidSeam and ErrInvalidAction.
func LoadScenario(r io.Reader) (Scenario, error) {
	if r == nil {
		return Scenario{}, fmt.Errorf("faultinjection: nil reader")
	}
	buf, err := io.ReadAll(r)
	if err != nil {
		return Scenario{}, fmt.Errorf("faultinjection: read scenario: %w", err)
	}
	if len(buf) == 0 {
		return Scenario{}, fmt.Errorf("faultinjection: empty scenario buffer")
	}
	var raw yamlScenario
	dec := yaml.NewDecoder(bytes.NewReader(buf))
	dec.KnownFields(true)
	if err := dec.Decode(&raw); err != nil {
		return Scenario{}, fmt.Errorf("faultinjection: decode scenario: %w", err)
	}
	out := Scenario{
		Name:        raw.Name,
		Description: raw.Description,
		Steps:       make([]Step, 0, len(raw.Steps)),
	}
	for i, step := range raw.Steps {
		converted, err := convertStep(step)
		if err != nil {
			return Scenario{}, fmt.Errorf("faultinjection: step %d: %w", i, err)
		}
		out.Steps = append(out.Steps, converted)
	}
	return out, nil
}

func convertStep(s yamlStep) (Step, error) {
	seam, err := ParseSeamPoint(s.Seam)
	if err != nil {
		return Step{}, err
	}
	action, err := ParseAction(s.Action)
	if err != nil {
		return Step{}, err
	}
	if s.DelayMs < 0 {
		return Step{}, fmt.Errorf("faultinjection: delay_ms = %d, want >= 0", s.DelayMs)
	}
	if s.Times == 0 || s.Times < unboundedTimes {
		return Step{}, fmt.Errorf("faultinjection: times = %d, want positive integer or -1", s.Times)
	}
	code := core.OK
	if s.ErrorCode != "" {
		parsed, ok := parseErrorCode(s.ErrorCode)
		if !ok {
			return Step{}, fmt.Errorf("faultinjection: unknown error_code %q", s.ErrorCode)
		}
		code = parsed
	}
	return Step{
		Seam:      seam,
		Action:    action,
		ErrorCode: code,
		Message:   s.Message,
		DelayMs:   s.DelayMs,
		Times:     s.Times,
	}, nil
}

func parseErrorCode(name string) (core.ErrorCode, bool) {
	for _, code := range core.AllErrorCodes() {
		if code.String() == name {
			return code, true
		}
	}
	return core.OK, false
}

// ApplyScenario resets h, then registers every Step in declaration order.
func ApplyScenario(h *Harness, s Scenario) error {
	if h == nil {
		return fmt.Errorf("faultinjection: nil harness")
	}
	h.Reset()
	for i, step := range s.Steps {
		// Scenarios can be built without LoadScenario, so re-check here rather than hit
		// the Register panic.
		if step.Times == 0 || step.Times < unboundedTimes {
			return fmt.Errorf("faultinjection: step %d: times = %d, want positive integer or -1", i, step.Times)
		}
		h.Register(step.Seam, step.toInjector())
	}
	return nil
}
