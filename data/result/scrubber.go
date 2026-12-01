package result

import (
	"context"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// RE2 is linear-time; the deadline guards slower validators.
const defaultScrubberDeadline = 50 * time.Millisecond

// RetryTrimmed retries a vetoed match with trailing space-separated tokens removed. Set it
// only for a decisive validator (a checksum): the accepted span is not re-checked against Regex.
type Pattern struct {
	Name         string
	Regions      []string
	Regex        *regexp.Regexp
	Validator    func(match string) bool
	RetryTrimmed bool
}

type Scrubber struct {
	registry map[string]Pattern
	deadline time.Duration
	// A ScrubText column scrubs against every registered pattern.
	allSorted []Pattern
}

// Duplicate names keep the last entry.
func NewScrubber(patterns []Pattern, deadline time.Duration) *Scrubber {
	if deadline <= 0 {
		deadline = defaultScrubberDeadline
	}
	registry := make(map[string]Pattern, len(patterns))
	for _, p := range patterns {
		registry[p.Name] = p
	}
	all := make([]Pattern, 0, len(registry))
	for _, p := range registry {
		all = append(all, p)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
	return &Scrubber{registry: registry, deadline: deadline, allSorted: all}
}

func (s *Scrubber) Name() string { return StageNameScrubber }

func (s *Scrubber) Apply(ctx context.Context, in []Row, meta PolicyMeta) ([]Row, StageStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, StageStats{}, err
	}
	if len(in) == 0 {
		return []Row{}, StageStats{}, nil
	}

	active, err := s.resolveActive(meta)
	if err != nil {
		return nil, StageStats{}, err
	}

	// A ScrubText column is scrubbed with every registered pattern, not the active set.
	rules, err := buildRuleIndex(meta.Rules)
	if err != nil {
		return nil, StageStats{}, err
	}

	out := make([]Row, len(in))
	var rowsScrubbed int64
	for i, row := range in {
		newCols := make([]Column, len(row.Columns))
		rowHit := false
		for j, col := range row.Columns {
			patterns := active
			if rule, ok := rules[normalizeColumnName(col.Name)]; ok && rule.Action == ActionScrubText {
				patterns = s.allSorted
			}
			newCol, hit, err := s.scrubColumn(ctx, col, patterns)
			if err != nil {
				return nil, StageStats{}, err
			}
			newCols[j] = newCol
			if hit {
				rowHit = true
			}
		}
		out[i] = Row{Columns: newCols}
		if rowHit {
			rowsScrubbed++
		}
	}

	return out, StageStats{RowsScrubbed: rowsScrubbed}, nil
}

// Nil or empty falls back to region defaults so `scrubber_patterns: []` cannot disable scrubbing.
func (s *Scrubber) resolveActive(meta PolicyMeta) ([]Pattern, error) {
	names := meta.ScrubberPatterns
	if len(names) == 0 {
		names = DefaultPatternNames(meta.Region)
	}
	out := make([]Pattern, 0, len(names))
	for _, n := range names {
		p, ok := s.registry[n]
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "scrubber_pattern_unknown")
		}
		out = append(out, p)
	}
	return out, nil
}

// Non-text and null columns are untouched, even under ScrubText.
func (s *Scrubber) scrubColumn(ctx context.Context, col Column, patterns []Pattern) (Column, bool, error) {
	if col.Value.IsNull || (col.Kind != KindString && col.Kind != KindBytes) {
		return col, false, nil
	}
	src := stringForMask(col)
	if src == "" {
		return col, false, nil
	}

	deadlineCtx, cancel := context.WithTimeout(ctx, s.deadline)
	defer cancel()

	out := src
	hit := false
	for _, p := range patterns {
		if err := deadlineCtx.Err(); err != nil {
			return Column{}, false, deadlineError(err)
		}
		next, fired, err := scrubOnePattern(deadlineCtx, out, p)
		if err != nil {
			return Column{}, false, err
		}
		if fired {
			hit = true
			out = next
		}
	}
	if !hit {
		return col, false, nil
	}
	if col.Kind == KindBytes {
		return Column{Name: col.Name, Kind: KindBytes, Value: Value{BytesVal: []byte(out)}}, true, nil
	}
	return Column{Name: col.Name, Kind: KindString, Value: Value{StringVal: out}}, true, nil
}

// Eight covers the longest grouped IBAN (34 characters).
const maxVetoRetries = 8

// A validator veto copies the span through verbatim; a shorter span is tried only when
// the pattern sets RetryTrimmed.
func scrubOnePattern(ctx context.Context, in string, p Pattern) (string, bool, error) {
	matches := p.Regex.FindAllStringIndex(in, -1)
	if len(matches) == 0 {
		return in, false, nil
	}
	placeholder := "[REDACTED:" + p.Name + "]"

	out := make([]byte, 0, len(in))
	cursor := 0
	fired := false
	for _, match := range matches {
		if err := ctx.Err(); err != nil {
			return "", false, deadlineError(err)
		}
		start, end := match[0], match[1]
		if p.Validator != nil && !p.Validator(in[start:end]) {
			shorter, ok := 0, false
			if p.RetryTrimmed {
				shorter, ok = trimmedValidEnd(in[start:end], p.Validator)
			}
			if !ok {
				out = append(out, in[cursor:end]...)
				cursor = end
				continue
			}
			end = start + shorter
		}
		out = append(out, in[cursor:start]...)
		out = append(out, placeholder...)
		cursor = end
		fired = true
	}
	out = append(out, in[cursor:]...)
	if !fired {
		return in, false, nil
	}
	return string(out), true, nil
}

// Trimming can only narrow what is replaced, never widen it.
func trimmedValidEnd(match string, validate func(string) bool) (int, bool) {
	end := len(match)
	for i := 0; i < maxVetoRetries; i++ {
		sep := strings.LastIndexAny(match[:end], " -")
		if sep <= 0 {
			return 0, false
		}
		end = sep
		if validate(match[:end]) {
			return end, true
		}
	}
	return 0, false
}

func deadlineError(err error) error {
	if err == context.DeadlineExceeded {
		return core.New(core.QUERY_TIMEOUT, "scrubber_deadline_exceeded")
	}
	return err
}
