package agent

import "testing"

func TestScopeAllows(t *testing.T) {
	tests := []struct {
		name   string
		scope  Scope
		source string
		want   bool
	}{
		{"zero scope denies", Scope{}, "tickets", false},
		{"empty source denies even under All", Scope{All: true}, "", false},
		{"All allows any named source", Scope{All: true}, "payroll", true},
		{"listed source allowed", Scope{Sources: []string{"tickets", "crm"}}, "crm", true},
		{"unlisted source denied", Scope{Sources: []string{"tickets"}}, "payroll", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.scope.Allows(tt.source); got != tt.want {
				t.Fatalf("Allows(%q) = %v, want %v", tt.source, got, tt.want)
			}
		})
	}
}

func TestPrincipalValidate(t *testing.T) {
	tests := []struct {
		name    string
		p       Principal
		wantErr bool
	}{
		{"missing tenant denies", Principal{AgentID: "a1", Scope: Scope{Sources: []string{"s"}}}, true},
		{"agent with empty scope denies", Principal{Tenant: "t", AgentID: "a1"}, true},
		{"agent with All scope denies", Principal{Tenant: "t", AgentID: "a1", Scope: Scope{All: true}}, true},
		{"agent with named scope ok", Principal{Tenant: "t", AgentID: "a1", Scope: Scope{Sources: []string{"tickets"}}}, false},
		{"operator without All denies", Principal{Tenant: "t"}, true},
		{"operator with All ok", Principal{Tenant: "t", Scope: Scope{All: true}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.p.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestIsAgent(t *testing.T) {
	if (Principal{}).IsAgent() {
		t.Fatal("zero principal must not be an agent")
	}
	if !(Principal{AgentID: "a"}).IsAgent() {
		t.Fatal("AgentID set must be an agent")
	}
}

func TestChannelLabel(t *testing.T) {
	if ChannelLabel("") != "sdk" || ChannelLabel(ChannelMCP) != "mcp" {
		t.Fatal("empty channel renders as sdk; mcp stays mcp")
	}
}

func TestValidateLineage(t *testing.T) {
	tests := []struct {
		name                          string
		agent, parent, root, workflow string
		depth                         int
		wantErr                       bool
	}{
		{"direct agent", "a", "", "", "", 0, false},
		{"depth 1", "c", "r", "r", "r", 1, false},
		{"depth 2", "g", "c", "r", "r", 2, false},
		{"depth over cap", "x", "g", "r", "r", 3, true},
		{"depth 0 with parent", "c", "r", "r", "r", 0, true},
		{"parent without root", "c", "r", "", "r", 1, true},
		{"depth 1 parent not root", "c", "p", "r", "r", 1, true},
		{"depth 2 parent is root", "g", "r", "r", "r", 2, true},
		{"own parent", "r", "r", "r", "r", 1, true},
		{"own root", "r", "c", "r", "r", 2, true},
		{"empty workflow", "c", "r", "r", "", 1, true},
		{"lineage without agent", "", "r", "r", "r", 1, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateLineage(tt.agent, tt.parent, tt.root, tt.workflow, tt.depth)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateLineage = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestPrincipalLineage(t *testing.T) {
	scope := Scope{Sources: []string{"tickets"}}
	child := Principal{Tenant: "t", AgentID: "c", ParentAgentID: "r", RootAgentID: "r", DelegationDepth: 1, ParentWorkflow: "r", Scope: scope}
	if err := child.Validate(); err != nil {
		t.Fatalf("child: %v", err)
	}
	if child.RoleSubject() != "r" || len(child.Ancestors()) != 1 {
		t.Fatalf("child role %q ancestors %v", child.RoleSubject(), child.Ancestors())
	}
	grand := Principal{Tenant: "t", AgentID: "g", ParentAgentID: "c", RootAgentID: "r", DelegationDepth: 2, ParentWorkflow: "r", Scope: scope}
	if got := grand.Ancestors(); len(got) != 2 || got[0] != "c" || got[1] != "r" {
		t.Fatalf("grandchild ancestors %v", got)
	}
	if (Principal{Tenant: "t", AgentID: "a", Scope: scope}).RoleSubject() != "a" {
		t.Fatal("direct agent must be its own role subject")
	}
	if err := (Principal{Tenant: "t", Scope: Scope{All: true}, ParentAgentID: "r"}).Validate(); err == nil {
		t.Fatal("operator principal with lineage must be refused")
	}
}

func TestOpaqueID(t *testing.T) {
	const hex32 = "0123456789abcdef0123456789abcdef"
	for _, tc := range []struct{ name, in, want string }{
		{"canonical lower", "01234567-89ab-cdef-0123-456789abcdef", hex32},
		{"canonical upper", "01234567-89AB-CDEF-0123-456789ABCDEF", hex32},
		{"already 32 hex", hex32, hex32},
		{"not a uuid", "usr_1", "usr_1"},
		{"empty", "", ""},
		{"uuid inside a longer string", "x01234567-89ab-cdef-0123-456789abcdef", "x01234567-89ab-cdef-0123-456789abcdef"},
		{"dashes in the wrong places", "0123456-789ab-cdef-0123-456789abcdef", "0123456-789ab-cdef-0123-456789abcdef"},
		{"non-hex in a uuid-shaped string", "0123456g-89ab-cdef-0123-456789abcdef", "0123456g-89ab-cdef-0123-456789abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := OpaqueID(tc.in); got != tc.want {
				t.Fatalf("OpaqueID(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
