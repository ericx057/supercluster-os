package policy

import (
	"fmt"
	"testing"
)

func TestMinGroupSize_Resolution(t *testing.T) {
	p := Policy{Agents: map[string]AgentPolicy{
		"strict": {Aggregation: &AggregationConfig{MinGroupSize: 20}},
		"plain":  {},
	}, Defaults: &AgentPolicy{Aggregation: &AggregationConfig{MinGroupSize: 8}}}
	if got := MinGroupSize(p, "strict"); got != 20 {
		t.Fatalf("role value: got %d", got)
	}
	if got := MinGroupSize(p, "plain"); got != 8 {
		t.Fatalf("defaults value: got %d", got)
	}
	if got := MinGroupSize(Policy{}, "x"); got != DefaultMinGroupSize {
		t.Fatalf("built-in default: got %d", got)
	}
}

func TestParse_AggregationValidated(t *testing.T) {
	base := "schema_version: 1\nagents:\n  r:\n    aggregation: {min_group_size: %s}\n"
	for _, bad := range []string{"0", "-1", "1000001"} {
		if _, err := Parse([]byte(fmt.Sprintf(base, bad))); err == nil {
			t.Fatalf("min_group_size %s must be refused", bad)
		}
	}
	p, err := Parse([]byte(fmt.Sprintf(base, "1")))
	if err != nil || p.Agents["r"].Aggregation.MinGroupSize != 1 {
		t.Fatalf("k=1 (disable) must parse: %+v %v", p.Agents["r"].Aggregation, err)
	}
	if _, err := Parse([]byte("schema_version: 1\ndefaults:\n  aggregation: {min_group_size: 0}\n")); err == nil {
		t.Fatal("defaults min_group_size 0 must be refused")
	}
}

func TestParse_DefaultsAggregationFoldsIntoAgents(t *testing.T) {
	raw := "schema_version: 1\ndefaults:\n  aggregation: {min_group_size: 8}\nagents:\n  r: {}\n  s:\n    aggregation: {min_group_size: 3}\n"
	p, err := Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Agents["r"].Aggregation.MinGroupSize; got != 8 {
		t.Fatalf("defaults k must fold into r: got %d", got)
	}
	if got := p.Agents["s"].Aggregation.MinGroupSize; got != 3 {
		t.Fatalf("role k must win: got %d", got)
	}
}

func TestMergeAgentPolicies_KeepsStricterK(t *testing.T) {
	a := AgentPolicy{Aggregation: &AggregationConfig{MinGroupSize: 10}}
	b := AgentPolicy{Aggregation: &AggregationConfig{MinGroupSize: 3}}
	if got := MergeAgentPolicies("r", a, b).Aggregation.MinGroupSize; got != 10 {
		t.Fatalf("a merge (break-glass grant) must never lower k: got %d", got)
	}
}

func TestMergeAgentPolicies_NilKCountsAsDefault(t *testing.T) {
	grant := AgentPolicy{Aggregation: &AggregationConfig{MinGroupSize: 2}}
	if got := MergeAgentPolicies("r", AgentPolicy{}, grant).Aggregation.MinGroupSize; got != DefaultMinGroupSize {
		t.Fatalf("grant k=2 on a role with no k must give %d, got %d", DefaultMinGroupSize, got)
	}
	if got := MergeAgentPolicies("r", grant, AgentPolicy{}).Aggregation.MinGroupSize; got != DefaultMinGroupSize {
		t.Fatalf("symmetric: got %d", got)
	}
	if got := MergeAgentPolicies("r", AgentPolicy{}, AgentPolicy{}).Aggregation; got != nil {
		t.Fatalf("both nil stays nil: %+v", got)
	}
}
