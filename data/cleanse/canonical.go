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

const canonicalFormat = "cleanse-approval/v2"

type canonicalRuleset struct {
	Format      string          `json:"format"`
	Tenant      string          `json:"tenant"`
	Version     int64           `json:"version"`
	Name        string          `json:"name"`
	Source      string          `json:"source"`
	Object      string          `json:"object"`
	Rules       []canonicalRule `json:"rules"`
	AvailableTo []string        `json:"available_to"`
}

// Canonicalise is the signing input, bound to tenant and version so an approval cannot be replayed elsewhere.
func Canonicalise(tenant string, v Version, rs Ruleset) (CanonicalRulesetBytes, error) {
	if tenant == "" || v <= 0 {
		return nil, core.New(core.CLEANSE_RULE_INVALID, "cleanse: canonicalise needs tenant and version")
	}
	rules := make([]canonicalRule, len(rs.Rules))
	for i, r := range rs.Rules {
		var params map[string]string
		if len(r.Params) > 0 {
			params = r.Params
		}
		rules[i] = canonicalRule{
			ID:        r.ID,
			Column:    r.Column,
			Type:      r.Type.String(),
			Ops:       append([]string(nil), r.Ops...),
			Reference: r.Reference,
			Params:    params,
		}
	}
	avail := append([]string(nil), rs.AvailableTo...)
	sort.Strings(avail)
	mirror := canonicalRuleset{
		Format:      canonicalFormat,
		Tenant:      tenant,
		Version:     v.Int64(),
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
