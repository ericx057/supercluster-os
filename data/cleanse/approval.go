package cleanse

import (
	"bytes"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/signature"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Approval struct {
	Signature signature.Signature
	Canonical CanonicalRulesetBytes
}

type ApprovalGate struct {
	ring *signature.KeyRing
}

func NewApprovalGate(ring *signature.KeyRing) (*ApprovalGate, error) {
	if ring == nil {
		return nil, core.New(core.INVALID_QUERY, "cleanse: nil key ring")
	}
	return &ApprovalGate{ring: ring}, nil
}

func (g *ApprovalGate) Verify(tenant string, v Version, rs Ruleset, app Approval) error {
	expected, err := Canonicalise(tenant, v, rs)
	if err != nil {
		return err
	}
	if !bytes.Equal(expected, app.Canonical) {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: approval canonical mismatch")
	}
	if err := g.ring.Verify(app.Canonical, app.Signature); err != nil {
		return core.New(core.CLEANSE_RULE_INVALID, "cleanse: approval signature invalid")
	}
	return nil
}
