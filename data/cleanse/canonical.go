package cleanse

import (
	"encoding/json"
	"sort"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type CanonicalRulesetBytes []byte

type canonicalRule struct {
	ID        string            `json:"id"`
	Column    string            `json:"column"`
	Type      string            `json:"type"`
	Ops       []string          `json:"ops"`
	Reference string            `json:"reference"`
	Params    map[string]string `json:"params"`
}

type canonicalRuleset struct {
	Name        string          `json:"name"`
	Source      string          `json:"source"`
	Object      string          `json:"object"`
	Rules       []canonicalRule `json:"rules"`
	AvailableTo []string        `json:"available_to"`
}

// Canonicalise is the signing input: rule and op order are preserved (they chain), AvailableTo is sorted.
func Canonicalise(rs Ruleset) (CanonicalRulesetBytes, error) {
	rules := make([]canonicalRule, len(rs.Rules))
	for i, r := range rs.Rules {
		rules[i] = canonicalRule{
			ID:        r.ID,
			Column:    r.Column,
			Type:      r.Type.String(),
			Ops:       append([]string(nil), r.Ops...),
			Reference: r.Reference,
			Params:    r.Params,
		}
	}
	avail := append([]string(nil), rs.AvailableTo...)
	sort.Strings(avail)
	mirror := canonicalRuleset{
		Name:        rs.Name,
		Source:      rs.Target.Source,
		Object:      rs.Target.Object,
		Rules:       rules,
		AvailableTo: avail,
	}
	out, err := json.Marshal(mirror)
	if err != nil {
		return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: canonicalise failed")
	}
	return CanonicalRulesetBytes(out), nil
}
