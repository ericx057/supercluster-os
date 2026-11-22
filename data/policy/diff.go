package policy

import (
	"sort"
	"strings"
)

type ChangeKind string

const (
	ChangeAdded    ChangeKind = "added"
	ChangeRemoved  ChangeKind = "removed"
	ChangeModified ChangeKind = "modified"
)

type EffectiveChangeKind string

const (
	EffectiveGained EffectiveChangeKind = "GAINED"
	EffectiveLost   EffectiveChangeKind = "LOST"
)

// FieldsChanged is set only for Modified entries.
type RuleChange struct {
	Kind          ChangeKind
	Agent         string
	Source        string
	RuleID        RuleID
	FieldsChanged []string
}

type EffectiveChange struct {
	Kind   EffectiveChangeKind
	Agent  string
	Source string
	Verb   Verb
	Schema string
	Table  string
}

// Diff slices are sorted deterministically.
type Diff struct {
	Added          []RuleChange
	Removed        []RuleChange
	Modified       []RuleChange
	EffectiveDelta []EffectiveChange
}

// DiffPolicies pairs rules with the same scope signature but different RuleIDs as Modified.
func DiffPolicies(prev, next Policy) Diff {
	var d Diff

	// Without IDs every rule collides on the empty id; AssignRuleIDs is idempotent.
	prev = prev.AssignRuleIDs()
	next = next.AssignRuleIDs()

	prevRules := flatten(prev)
	nextRules := flatten(next)

	prevByID := make(map[RuleID]flatRule, len(prevRules))
	for _, r := range prevRules {
		prevByID[r.id] = r
	}
	nextByID := make(map[RuleID]flatRule, len(nextRules))
	for _, r := range nextRules {
		nextByID[r.id] = r
	}

	unchanged := make(map[RuleID]struct{}, len(prevByID))
	for id := range prevByID {
		if _, ok := nextByID[id]; ok {
			unchanged[id] = struct{}{}
		}
	}

	// The scope signature is deliberately looser than computeRuleID; that is what
	// makes Modified detection possible.
	prevRemain := remainingByScope(prevRules, unchanged)
	nextRemain := remainingByScope(nextRules, unchanged)

	for sig, prevList := range prevRemain {
		nextList := nextRemain[sig]
		paired := minInt(len(prevList), len(nextList))
		for i := 0; i < paired; i++ {
			pr := prevList[i]
			fields := diffFields(pr.op, nextList[i].op)
			if len(fields) == 0 {
				continue
			}
			d.Modified = append(d.Modified, RuleChange{
				Kind:          ChangeModified,
				Agent:         pr.agent,
				Source:        pr.source,
				RuleID:        pr.id,
				FieldsChanged: fields,
			})
		}
		for i := paired; i < len(prevList); i++ {
			pr := prevList[i]
			d.Removed = append(d.Removed, RuleChange{
				Kind:   ChangeRemoved,
				Agent:  pr.agent,
				Source: pr.source,
				RuleID: pr.id,
			})
		}
		for i := paired; i < len(nextList); i++ {
			nr := nextList[i]
			d.Added = append(d.Added, RuleChange{
				Kind:   ChangeAdded,
				Agent:  nr.agent,
				Source: nr.source,
				RuleID: nr.id,
			})
		}
		delete(nextRemain, sig)
	}
	for _, nextList := range nextRemain {
		for _, nr := range nextList {
			d.Added = append(d.Added, RuleChange{
				Kind:   ChangeAdded,
				Agent:  nr.agent,
				Source: nr.source,
				RuleID: nr.id,
			})
		}
	}

	d.EffectiveDelta = effectiveDelta(prevRules, nextRules)

	sortRuleChanges(d.Added)
	sortRuleChanges(d.Removed)
	sortRuleChanges(d.Modified)
	sortEffectiveChanges(d.EffectiveDelta)
	return d
}

type flatRule struct {
	agent  string
	source string
	id     RuleID
	op     OperationRule
}

// Order is deterministic: Modified detection pairs rules positionally.
func flatten(p Policy) []flatRule {
	var out []flatRule
	agents := sortedKeys(p.Agents)
	for _, a := range agents {
		sources := sortedKeys(p.Agents[a].Sources)
		for _, s := range sources {
			for _, op := range p.Agents[a].Sources[s].Operations {
				out = append(out, flatRule{
					agent:  a,
					source: s,
					id:     op.ID,
					op:     op,
				})
			}
		}
	}
	return out
}

func remainingByScope(rules []flatRule, unchanged map[RuleID]struct{}) map[string][]flatRule {
	out := make(map[string][]flatRule)
	for _, r := range rules {
		if _, ok := unchanged[r.id]; ok {
			continue
		}
		sig := scopeSig(r)
		out[sig] = append(out[sig], r)
	}
	return out
}

func scopeSig(r flatRule) string {
	var sb strings.Builder
	sb.WriteString(r.agent)
	sb.WriteByte('|')
	sb.WriteString(r.source)
	sb.WriteByte('|')
	sb.WriteString(string(r.op.Verb))
	sb.WriteByte('|')
	sb.WriteString(r.op.Schema)
	sb.WriteByte('|')
	if r.op.Wildcard {
		sb.WriteString("*")
	} else {
		sb.WriteString(sortedJoin(r.op.Tables))
	}
	sb.WriteByte('|')
	sb.WriteString(r.op.TablesMatch)
	return sb.String()
}

func diffFields(a, b OperationRule) []string {
	var fields []string
	if !equalStringSlices(a.Constraints, b.Constraints) {
		fields = append(fields, "constraints")
	}
	if a.RowFilter != b.RowFilter {
		fields = append(fields, "row_filter")
	}
	if !equalStringSlices(a.FiltersRequired, b.FiltersRequired) {
		fields = append(fields, "filters_required")
	}
	if !equalStringSlices(a.ApprovalRequired, b.ApprovalRequired) {
		fields = append(fields, "approval_required")
	}
	if !equalStringSlices(a.RedactResponse, b.RedactResponse) {
		fields = append(fields, "redact_response")
	}
	if a.AuditRequired != b.AuditRequired {
		fields = append(fields, "audit_required")
	}
	if !equalColumnScope(a.Columns, b.Columns) {
		fields = append(fields, "columns")
	}
	if !equalCostCaps(a.CostCaps, b.CostCaps) {
		fields = append(fields, "cost_caps")
	}
	if !equalStringSlices(a.TablesExclude, b.TablesExclude) {
		fields = append(fields, "tables_exclude")
	}
	// Grant identity is in computeRuleID but not scopeSig; without these, swapping one
	// grant for another produces an empty diff.
	if a.GrantID != b.GrantID {
		fields = append(fields, "grant_id")
	}
	if !a.GrantExpiresAt.Equal(b.GrantExpiresAt) {
		fields = append(fields, "grant_expires_at")
	}
	if a.GrantAgentID != b.GrantAgentID {
		fields = append(fields, "grant_agent_id")
	}
	return fields
}

// Wildcard and regex rules project against the union of explicit tables so the
// result is finite.
func effectiveDelta(prev, next []flatRule) []EffectiveChange {
	universe := tableUniverse(prev, next)
	prevSet := projectAllow(prev, universe)
	nextSet := projectAllow(next, universe)

	var out []EffectiveChange
	for tup := range nextSet {
		if _, ok := prevSet[tup]; !ok {
			out = append(out, EffectiveChange{
				Kind:   EffectiveGained,
				Agent:  tup.agent,
				Source: tup.source,
				Verb:   tup.verb,
				Schema: tup.schema,
				Table:  tup.table,
			})
		}
	}
	for tup := range prevSet {
		if _, ok := nextSet[tup]; !ok {
			out = append(out, EffectiveChange{
				Kind:   EffectiveLost,
				Agent:  tup.agent,
				Source: tup.source,
				Verb:   tup.verb,
				Schema: tup.schema,
				Table:  tup.table,
			})
		}
	}
	return out
}

type accessTuple struct {
	agent  string
	source string
	verb   Verb
	schema string
	table  string
}

func tableUniverse(prev, next []flatRule) map[string]map[string]struct{} {
	universe := make(map[string]map[string]struct{})
	add := func(rules []flatRule) {
		for _, r := range rules {
			schema := r.op.Schema
			if universe[schema] == nil {
				universe[schema] = make(map[string]struct{})
			}
			for _, t := range r.op.Tables {
				universe[schema][t] = struct{}{}
			}
		}
	}
	add(prev)
	add(next)
	return universe
}

func projectAllow(rules []flatRule, universe map[string]map[string]struct{}) map[accessTuple]struct{} {
	out := make(map[accessTuple]struct{})
	for _, r := range rules {
		op := r.op
		var tables []string
		switch {
		case op.Wildcard:
			for t := range universe[op.Schema] {
				tables = append(tables, t)
			}
		case op.TablesMatch != "" && op.TablesPattern() != nil:
			for t := range universe[op.Schema] {
				if op.TablesPattern().MatchString(t) {
					tables = append(tables, t)
				}
			}
		default:
			tables = op.Tables
		}
		for _, t := range tables {
			out[accessTuple{
				agent:  r.agent,
				source: r.source,
				verb:   op.Verb,
				schema: op.Schema,
				table:  t,
			}] = struct{}{}
		}
	}
	return out
}

// Order-sensitive: list order is significant in policy rules.
func equalStringSlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func equalColumnScope(a, b *ColumnScope) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return equalStringSlices(a.Include, b.Include) && equalStringSlices(a.Exclude, b.Exclude)
}

func equalCostCaps(a, b *CostCaps) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.BigQueryBytesPerDay == b.BigQueryBytesPerDay &&
		a.SnowflakeCreditsPerDay == b.SnowflakeCreditsPerDay
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func sortRuleChanges(rs []RuleChange) {
	sort.SliceStable(rs, func(i, j int) bool {
		if rs[i].Agent != rs[j].Agent {
			return rs[i].Agent < rs[j].Agent
		}
		if rs[i].Source != rs[j].Source {
			return rs[i].Source < rs[j].Source
		}
		return rs[i].RuleID < rs[j].RuleID
	})
}

func sortEffectiveChanges(es []EffectiveChange) {
	sort.SliceStable(es, func(i, j int) bool {
		if es[i].Agent != es[j].Agent {
			return es[i].Agent < es[j].Agent
		}
		if es[i].Source != es[j].Source {
			return es[i].Source < es[j].Source
		}
		if es[i].Verb != es[j].Verb {
			return es[i].Verb < es[j].Verb
		}
		if es[i].Schema != es[j].Schema {
			return es[i].Schema < es[j].Schema
		}
		if es[i].Table != es[j].Table {
			return es[i].Table < es[j].Table
		}
		return es[i].Kind < es[j].Kind
	})
}

// String output is sorted, so equal diffs render byte-identical.
func (d Diff) String() string {
	var lines []string
	for _, r := range d.Added {
		lines = append(lines, "+ added rule "+r.Agent+"/"+r.Source+" "+string(r.RuleID))
	}
	for _, r := range d.Removed {
		lines = append(lines, "- removed rule "+r.Agent+"/"+r.Source+" "+string(r.RuleID))
	}
	for _, r := range d.Modified {
		lines = append(lines, "~ modified rule "+r.Agent+"/"+r.Source+" "+string(r.RuleID)+" fields=["+strings.Join(r.FieldsChanged, ",")+"]")
	}
	for _, e := range d.EffectiveDelta {
		lines = append(lines, string(e.Kind)+" "+e.Agent+"/"+e.Source+" "+string(e.Verb)+" "+e.Schema+"."+e.Table)
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}
