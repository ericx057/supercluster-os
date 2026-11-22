// Package agent defines the agent principal model. It is stdlib-only so any
// module can import it.
package agent

import "errors"

// Scope's zero value denies everything. All is set only by the auth boundary
// for non-agent tokens, never parsed from an agent claim.
type Scope struct {
	All     bool
	Sources []string
}

func (s Scope) Allows(source string) bool {
	if source == "" {
		return false
	}
	if s.All {
		return true
	}
	for _, src := range s.Sources {
		if src == source {
			return true
		}
	}
	return false
}

// Budget zero fields mean "not declared", never "unlimited".
type Budget struct {
	RequestsPerMin int
	MaxCostUnits   int64
}

type Class string

const (
	ClassInteractive Class = "interactive"
	ClassBatch       Class = "batch" // default (fail-safe)
)

// Principal with AgentID == "" is an operator, which carries the All scope.
type Principal struct {
	Tenant         string
	AgentID        string
	ParentWorkflow string
	// Set only on a subagent; all empty/zero on a directly issued agent.
	ParentAgentID   string
	RootAgentID     string
	DelegationDepth int
	Scope           Scope
	Budget          Budget
	Class           Class
	Channel         string // "" (sdk) or ChannelMCP; set only by the transport
	// Set from the verified agent_owner claim, never from a request.
	Owner string
}

// OpaqueID rewrites a canonical UUID, any case, to 32 lowercase hex chars and
// returns anything else unchanged; audit records reject UUID-shaped strings.
func OpaqueID(s string) string {
	if len(s) != canonicalUUIDLen {
		return s
	}
	var hexDigits [uuidHexDigits]byte
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isUUIDHyphenPos(i) {
			if c != '-' {
				return s
			}
			continue
		}
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'f':
		case c >= 'A' && c <= 'F':
			c += 'a' - 'A'
		default:
			return s
		}
		hexDigits[n] = c
		n++
	}
	return string(hexDigits[:])
}

const (
	canonicalUUIDLen = 36 // 8-4-4-4-12 hex groups with hyphens
	uuidHexDigits    = 32
)

func isUUIDHyphenPos(i int) bool { return i == 8 || i == 13 || i == 18 || i == 23 }

// At depth 2 the parent and root claims name every ancestor, so the whole
// chain can be checked without an act-chain walk.
const MaxDelegationDepth = 2

func (p Principal) IsDelegated() bool { return p.ParentAgentID != "" }

// RoleSubject is the root agent for a subagent: it has no role of its own.
func (p Principal) RoleSubject() string {
	if p.IsDelegated() {
		return p.RootAgentID
	}
	return p.AgentID
}

// Ancestors returns the distinct ancestor agent ids, parent first.
func (p Principal) Ancestors() []string {
	if !p.IsDelegated() {
		return nil
	}
	if p.RootAgentID == p.ParentAgentID {
		return []string{p.ParentAgentID}
	}
	return []string{p.ParentAgentID, p.RootAgentID}
}

// ValidateLineage: depth 1 names the root as its parent, depth 2 a distinct
// parent, nobody is their own ancestor, and the workflow is never empty.
func ValidateLineage(agentID, parent, root, workflow string, depth int) error {
	if parent == "" && root == "" && depth == 0 {
		return nil
	}
	switch {
	case agentID == "":
		return errors.New("principal: delegation claims on a non-agent token")
	case parent == "" || root == "":
		return errors.New("principal: a subagent must name both its parent and its root")
	case depth < 1 || depth > MaxDelegationDepth:
		return errors.New("principal: delegation depth out of range")
	case depth == 1 && parent != root:
		return errors.New("principal: a depth-1 subagent's parent is its root")
	case depth > 1 && parent == root:
		return errors.New("principal: a deeper subagent's parent is not its root")
	case agentID == parent || agentID == root:
		return errors.New("principal: an agent cannot be its own ancestor")
	case workflow == "":
		return errors.New("principal: a subagent inherits a non-empty workflow")
	}
	return nil
}

const ChannelMCP = "mcp"

func ChannelLabel(ch string) string {
	if ch == "" {
		return "sdk"
	}
	return ch
}

func (p Principal) IsAgent() bool { return p.AgentID != "" }

// Validate requires a tenant plus a non-All scope for an agent, or the
// explicit All scope for an operator.
func (p Principal) Validate() error {
	if p.Tenant == "" {
		return errors.New("principal: tenant is required")
	}
	if p.IsAgent() {
		if p.Scope.All {
			return errors.New("principal: agent scope cannot be unrestricted")
		}
		if len(p.Scope.Sources) == 0 {
			return errors.New("principal: agent scope must name at least one source")
		}
		return ValidateLineage(p.AgentID, p.ParentAgentID, p.RootAgentID, p.ParentWorkflow, p.DelegationDepth)
	}
	if p.ParentAgentID != "" || p.RootAgentID != "" || p.DelegationDepth != 0 {
		return errors.New("principal: delegation claims on a non-agent token")
	}
	if !p.Scope.All {
		return errors.New("principal: operator principal requires the explicit All scope")
	}
	return nil
}
