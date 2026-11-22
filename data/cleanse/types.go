package cleanse

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

type RuleType int

const (
	RuleTypeUnspecified RuleType = iota
	RuleTypeNormalize
	RuleTypeCoerce
	RuleTypeStandardize
	RuleTypeImpute
	RuleTypeValidateQuarantine
)

var ruleTypeNames = map[RuleType]string{
	RuleTypeNormalize:          "normalize",
	RuleTypeCoerce:             "coerce",
	RuleTypeStandardize:        "standardize",
	RuleTypeImpute:             "impute",
	RuleTypeValidateQuarantine: "validate_or_quarantine",
}

func (t RuleType) String() string {
	if n, ok := ruleTypeNames[t]; ok {
		return n
	}
	return "unspecified"
}

type Rule struct {
	ID        string            `json:"id"`
	Column    string            `json:"column"`
	Type      RuleType          `json:"type"`
	Ops       []string          `json:"ops,omitempty"`
	Reference string            `json:"reference,omitempty"`
	Params    map[string]string `json:"params,omitempty"`
}

func (r Rule) Validate() error {
	if r.ID == "" {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: rule missing id")
	}
	if r.Column == "" {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: rule missing column")
	}
	if _, ok := ruleTypeNames[r.Type]; !ok {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: rule unknown type")
	}
	return nil
}

type Target struct {
	Source string `json:"source"`
	Object string `json:"object"`
}

type Ruleset struct {
	Name        string   `json:"name"`
	Target      Target   `json:"target"`
	Rules       []Rule   `json:"rules"`
	AvailableTo []string `json:"available_to,omitempty"`
}

func (rs Ruleset) Validate() error {
	if rs.Name == "" {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: ruleset missing name")
	}
	if rs.Target.Source == "" || rs.Target.Object == "" {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: ruleset missing target")
	}
	if len(rs.Rules) == 0 {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: ruleset has no rules")
	}
	seen := make(map[string]bool, len(rs.Rules))
	for _, r := range rs.Rules {
		if err := r.Validate(); err != nil {
			return err
		}
		if seen[r.ID] {
			return core.New(core.CLEANSE_RULE_INVALID, "cleanse: duplicate rule id")
		}
		seen[r.ID] = true
	}
	return nil
}

func (rs Ruleset) Columns() []string {
	seen := map[string]bool{}
	var out []string
	add := func(col string) {
		if col == "" || seen[col] {
			return
		}
		seen[col] = true
		out = append(out, col)
	}
	for _, r := range rs.Rules {
		add(r.Column)
		if r.Type == RuleTypeImpute {
			add(r.Params["from_column"])
		}
	}
	return out
}
