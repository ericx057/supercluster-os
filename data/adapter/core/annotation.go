package core

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// Sensitivity values are wire-stable; reordering breaks every policy reference.
type Sensitivity int

const (
	SensitivityPublic Sensitivity = 0
	// SensitivityInternal is not for unauthenticated paths.
	SensitivityInternal Sensitivity = 1
	// SensitivityConfidential is redacted in logs and dashboards.
	SensitivityConfidential Sensitivity = 2
	// SensitivityRestricted: drift quarantines the column and the classifier sampler skips it.
	SensitivityRestricted Sensitivity = 3
)

var sensitivityNames = map[Sensitivity]string{
	SensitivityPublic:       "PUBLIC",
	SensitivityInternal:     "INTERNAL",
	SensitivityConfidential: "CONFIDENTIAL",
	SensitivityRestricted:   "RESTRICTED",
}

func (s Sensitivity) String() string {
	if name, ok := sensitivityNames[s]; ok {
		return name
	}
	return "UNKNOWN_SENSITIVITY"
}

// AtLeast: policy code must use this rather than integer comparison.
func (s Sensitivity) AtLeast(other Sensitivity) bool {
	return int(s) >= int(other)
}

func (s Sensitivity) valid() bool {
	_, ok := sensitivityNames[s]
	return ok
}

func ParseSensitivity(name string) (Sensitivity, bool) {
	for s, n := range sensitivityNames {
		if n == name {
			return s, true
		}
	}
	return Sensitivity(0), false
}

// RedactionRule values are wire-stable; new rules extend at the high end.
type RedactionRule int

const (
	RedactionNone RedactionRule = 0
	// RedactionHash replaces the value with a stable lowercase-hex digest.
	RedactionHash RedactionRule = 1
	// RedactionMask reveals part of the value, e.g. the last four digits.
	RedactionMask RedactionRule = 2
	RedactionNull RedactionRule = 3
	RedactionDrop RedactionRule = 4
	// RedactionSummarise emits count, range and cardinality, never raw values.
	RedactionSummarise RedactionRule = 5
	// RedactionCustom applies an operator-supplied transform.
	RedactionCustom RedactionRule = 6
	// RedactionScrubText runs every registered PII detector over free-form prose, not only the
	// region defaults: the column's tier says nothing about what the prose contains.
	RedactionScrubText RedactionRule = 7
)

var redactionNames = map[RedactionRule]string{
	RedactionNone:      "NONE",
	RedactionHash:      "HASH",
	RedactionMask:      "MASK",
	RedactionNull:      "NULL",
	RedactionDrop:      "DROP",
	RedactionSummarise: "SUMMARISE",
	RedactionCustom:    "CUSTOM",
	RedactionScrubText: "SCRUB_TEXT",
}

func (r RedactionRule) String() string {
	if name, ok := redactionNames[r]; ok {
		return name
	}
	return "UNKNOWN_REDACTION"
}

func (r RedactionRule) valid() bool {
	_, ok := redactionNames[r]
	return ok
}

func ParseRedactionRule(name string) (RedactionRule, bool) {
	for r, n := range redactionNames {
		if n == name {
			return r, true
		}
	}
	return RedactionRule(0), false
}

// Suggested* fields come from the classifier and are never auto-applied.
// Sample values are never stored on an Annotation.
type Annotation struct {
	Description string        `json:"description"`
	Sensitivity Sensitivity   `json:"sensitivity"`
	Redaction   RedactionRule `json:"redaction"`
	// Tags: blank entries fail Validate.
	Tags                 []string    `json:"tags,omitempty"`
	LineageHints         []string    `json:"lineage_hints,omitempty"`
	SuggestedSensitivity Sensitivity `json:"suggested_sensitivity"`
	SuggestedCategory    string      `json:"suggested_category"`
	// SuggestedConfidence is in [0.0, 1.0].
	SuggestedConfidence float64 `json:"suggested_confidence"`
	// SuggestedAt zero means no suggestion; HasSuggestion keys on it.
	SuggestedAt      time.Time `json:"suggested_at"`
	SuggestionSource string    `json:"suggestion_source"`
}

func (a *Annotation) Validate() error {
	if a == nil {
		return nil
	}
	if !a.Sensitivity.valid() {
		return fmt.Errorf("annotation: invalid sensitivity %d: %w", int(a.Sensitivity), errInvalidSensitivity)
	}
	if !a.SuggestedSensitivity.valid() {
		return fmt.Errorf("annotation: invalid suggested_sensitivity %d: %w", int(a.SuggestedSensitivity), errInvalidSensitivity)
	}
	if !a.Redaction.valid() {
		return fmt.Errorf("annotation: invalid redaction %d: %w", int(a.Redaction), errInvalidRedaction)
	}
	for i, tag := range a.Tags {
		if strings.TrimSpace(tag) == "" {
			return fmt.Errorf("annotation: tag[%d] is empty or whitespace-only: %w", i, errEmptyTag)
		}
	}
	if math.IsNaN(a.SuggestedConfidence) || a.SuggestedConfidence < 0.0 || a.SuggestedConfidence > 1.0 {
		return fmt.Errorf("annotation: suggested_confidence %v outside [0.0, 1.0]: %w", a.SuggestedConfidence, errConfidenceRange)
	}
	return nil
}

func (a *Annotation) IsRestricted() bool {
	if a == nil {
		return false
	}
	return a.Sensitivity == SensitivityRestricted
}

// HasSuggestion keys on SuggestedAt because the other suggestion fields can legitimately be zero.
func (a *Annotation) HasSuggestion() bool {
	if a == nil {
		return false
	}
	return !a.SuggestedAt.IsZero()
}

var (
	errInvalidSensitivity = errors.New("invalid sensitivity")
	errInvalidRedaction   = errors.New("invalid redaction rule")
	errEmptyTag           = errors.New("empty tag")
	errConfidenceRange    = errors.New("confidence out of range")
)
