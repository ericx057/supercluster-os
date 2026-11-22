package policy

import "fmt"

// DefaultMinGroupSize is k when neither the role nor the bundle defaults set one.
const DefaultMinGroupSize = 5

const maxMinGroupSize = 1_000_000

// AggregationConfig bounds governed aggregates for a role; MinGroupSize 1 disables suppression.
type AggregationConfig struct {
	MinGroupSize int `yaml:"min_group_size"`
}

func ValidateAggregation(a *AggregationConfig) error {
	if a == nil {
		return nil
	}
	if a.MinGroupSize < 1 || a.MinGroupSize > maxMinGroupSize {
		return fmt.Errorf("aggregation.min_group_size must be 1..%d, got %d", maxMinGroupSize, a.MinGroupSize)
	}
	return nil
}

// MinGroupSize resolves k: the role's value, else the bundle defaults', else DefaultMinGroupSize.
func MinGroupSize(p Policy, role string) int {
	if a := p.Agents[role].Aggregation; a != nil {
		return a.MinGroupSize
	}
	if p.Defaults != nil && p.Defaults.Aggregation != nil {
		return p.Defaults.Aggregation.MinGroupSize
	}
	return DefaultMinGroupSize
}

// maxAggregation keeps the larger k; a nil side counts as DefaultMinGroupSize so a grant cannot lower it.
func maxAggregation(a, b *AggregationConfig) *AggregationConfig {
	if a == nil && b == nil {
		return nil
	}
	return &AggregationConfig{MinGroupSize: max(kOrDefault(a), kOrDefault(b))}
}

func kOrDefault(a *AggregationConfig) int {
	if a == nil {
		return DefaultMinGroupSize
	}
	return a.MinGroupSize
}
