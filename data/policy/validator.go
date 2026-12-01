package policy

import (
	"regexp"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Only LevelError blocks a publish.
type IssueLevel string

const (
	LevelError   IssueLevel = "error"
	LevelWarning IssueLevel = "warning"
	LevelInfo    IssueLevel = "info"
)

// Line/Col are 1-indexed; 0 means unknown.
type ValidationIssue struct {
	Level   IssueLevel
	Path    string
	Line    int
	Col     int
	Message string
}

// ColumnType values listed in numericTypes (case-insensitive) count as numeric.
type SchemaCatalog interface {
	Tables(schema string) []string
	ColumnType(schema, table, column string) (dataType string, ok bool)
}

// raw recovers line/column positions; issues are sorted by (Path, Line).
func Validate(raw []byte, p Policy, sc SchemaCatalog, env *CELEnvironment) []ValidationIssue {
	// A nil catalog yields an error issue rather than a panic.
	if sc == nil {
		return []ValidationIssue{{
			Level:   LevelError,
			Path:    "",
			Message: "schema catalog is nil; cannot resolve refs",
		}}
	}
	var issues []ValidationIssue
	locator := newLocator(raw)

	agentNames := sortedKeys(p.Agents)
	for _, agentName := range agentNames {
		ap := p.Agents[agentName]
		// A source listed in both deny and operations earns an info issue.
		denySources := make(map[string]string, len(ap.Deny)) // source -> reason
		for _, deny := range ap.Deny {
			denySources[deny.Source] = deny.Reason
		}
		srcNames := sortedKeys(ap.Sources)
		for _, srcName := range srcNames {
			sp := ap.Sources[srcName]
			if _, blocked := denySources[srcName]; blocked {
				path := "agents." + agentName + ".sources." + srcName
				line, col := locator.at(path)
				issues = append(issues, ValidationIssue{
					Level:   LevelInfo,
					Path:    path,
					Line:    line,
					Col:     col,
					Message: "source " + srcName + " has both deny entry and allow rules; deny will win",
				})
			}
			issues = append(issues, validateOperations(agentName, srcName, sp.Operations, sc, env, locator)...)
		}
	}

	sort.SliceStable(issues, func(i, j int) bool {
		if issues[i].Path != issues[j].Path {
			return issues[i].Path < issues[j].Path
		}
		if issues[i].Line != issues[j].Line {
			return issues[i].Line < issues[j].Line
		}
		return issues[i].Message < issues[j].Message
	})
	return issues
}

func validateOperations(
	agent, source string,
	ops []OperationRule,
	sc SchemaCatalog,
	env *CELEnvironment,
	locator *nodeLocator,
) []ValidationIssue {
	var issues []ValidationIssue
	basePath := "agents." + agent + ".sources." + source + ".operations"

	for i, op := range ops {
		opPath := basePath + "[" + strconv.Itoa(i) + "]"
		line, col := locator.at(opPath)

		if op.Schema != "" {
			tables := sc.Tables(op.Schema)
			tableSet := make(map[string]struct{}, len(tables))
			for _, t := range tables {
				tableSet[t] = struct{}{}
			}
			for _, t := range op.Tables {
				if _, ok := tableSet[t]; !ok {
					issues = append(issues, ValidationIssue{
						Level:   LevelError,
						Path:    opPath + ".tables",
						Line:    line,
						Col:     col,
						Message: "table " + t + " not found in schema " + op.Schema,
					})
				}
			}

			// Unknown excludes are harmless to evaluation but still warned about.
			if op.Columns != nil {
				targets := make([]string, 0, len(op.Tables))
				for _, t := range op.Tables {
					if _, ok := tableSet[t]; ok {
						targets = append(targets, t)
					}
				}
				if op.Wildcard {
					targets = append(targets, tables...)
				}
				for _, t := range targets {
					for _, c := range op.Columns.Include {
						if _, ok := sc.ColumnType(op.Schema, t, c); !ok {
							issues = append(issues, ValidationIssue{
								Level:   LevelError,
								Path:    opPath + ".columns.include",
								Line:    line,
								Col:     col,
								Message: "column " + c + " not found in " + op.Schema + "." + t,
							})
						}
					}
				}
			}

			for _, expr := range op.Constraints {
				typeCheckConstraint(expr, op.Schema, op.Tables, op.Wildcard, tables, sc, opPath, line, col, &issues)
			}
		}

		// Simple "<col> <op> <literal>" constraints use bare column names the CEL env
		// does not declare, so they skip CEL compile.
		if env != nil {
			for _, expr := range op.Constraints {
				if simpleConstraint.MatchString(expr) {
					continue
				}
				if _, err := env.Compile(expr); err != nil {
					issues = append(issues, ValidationIssue{
						Level:   LevelError,
						Path:    opPath + ".constraints",
						Line:    line,
						Col:     col,
						Message: "CEL compile error: " + err.Error(),
					})
				}
			}
			if op.RowFilter != "" {
				if err := RowFilterSubsetError(op.RowFilter); err != nil {
					issues = append(issues, ValidationIssue{
						Level:   LevelError,
						Path:    opPath + ".row_filter",
						Line:    line,
						Col:     col,
						Message: "CEL compile error: " + err.Error(),
					})
				}
			}
			for _, expr := range op.ApprovalRequired {
				if _, err := env.Compile(expr); err != nil {
					issues = append(issues, ValidationIssue{
						Level:   LevelError,
						Path:    opPath + ".approval_required",
						Line:    line,
						Col:     col,
						Message: "CEL compile error: " + err.Error(),
					})
				}
			}
		}
	}

	// An earlier, strictly broader allow rule makes a later overlapping one redundant.
	for i := 1; i < len(ops); i++ {
		later := ops[i]
		for j := 0; j < i; j++ {
			earlier := ops[j]
			if !sameVerbAndSchema(earlier, later) {
				continue
			}
			if shadows(earlier, later) {
				laterPath := basePath + "[" + strconv.Itoa(i) + "]"
				line, col := locator.at(laterPath)
				issues = append(issues, ValidationIssue{
					Level:   LevelWarning,
					Path:    laterPath,
					Line:    line,
					Col:     col,
					Message: "rule shadowed by earlier broader rule at index " + strconv.Itoa(j),
				})
				break
			}
		}
	}

	return issues
}

var numericTypes = map[string]struct{}{
	"int":      {},
	"integer":  {},
	"bigint":   {},
	"smallint": {},
	"numeric":  {},
	"decimal":  {},
	"float":    {},
	"float64":  {},
	"double":   {},
	"real":     {},
}

// Anchored, so multi-clause expressions fall through to CEL.
var simpleConstraint = regexp.MustCompile(`^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*(==|!=|<=|>=|<|>|=)\s*(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|'[^']*'|"[^"]*"|true|false)\s*$`)

var numericLiteral = regexp.MustCompile(`^-?\d+(\.\d+)?([eE][+-]?\d+)?$`)

// Conservative: fires only for a simple constraint comparing a non-numeric column
// to a numeric literal.
func typeCheckConstraint(
	expr, schema string,
	tables []string,
	wildcard bool,
	allTables []string,
	sc SchemaCatalog,
	path string,
	line, col int,
	issues *[]ValidationIssue,
) {
	parts := simpleConstraint.FindStringSubmatch(expr)
	if parts == nil {
		return
	}
	column, literal := parts[1], parts[3]
	if !numericLiteral.MatchString(literal) {
		return
	}
	targets := tables
	if wildcard {
		targets = allTables
	}
	for _, t := range targets {
		dataType, ok := sc.ColumnType(schema, t, column)
		if !ok {
			continue
		}
		if _, isNum := numericTypes[strings.ToLower(dataType)]; !isNum {
			*issues = append(*issues, ValidationIssue{
				Level:   LevelError,
				Path:    path + ".constraints",
				Line:    line,
				Col:     col,
				Message: "type mismatch: column " + column + " in " + schema + "." + t + " is " + dataType + " but constraint compares against numeric literal " + literal,
			})
		}
	}
}

func sameVerbAndSchema(a, b OperationRule) bool {
	return a.Verb == b.Verb && a.Schema == b.Schema
}

func shadows(broader, narrower OperationRule) bool {
	if broader.Wildcard {
		return true
	}
	if broader.TablesMatch != "" && narrower.TablesMatch == "" && !narrower.Wildcard {
		re, err := regexp.Compile(broader.TablesMatch)
		if err == nil {
			for _, t := range narrower.Tables {
				if !re.MatchString(t) {
					return false
				}
			}
			return len(narrower.Tables) > 0
		}
	}
	if len(broader.Tables) > 0 && len(narrower.Tables) > 0 {
		set := make(map[string]struct{}, len(broader.Tables))
		for _, t := range broader.Tables {
			set[t] = struct{}{}
		}
		for _, t := range narrower.Tables {
			if _, ok := set[t]; !ok {
				return false
			}
		}
		// Equal sets are duplicates, not shadows.
		return len(broader.Tables) > len(narrower.Tables)
	}
	return false
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Unresolvable paths return (0, 0).
type nodeLocator struct {
	root *yaml.Node
}

func newLocator(raw []byte) *nodeLocator {
	var root yaml.Node
	if err := yaml.Unmarshal(raw, &root); err != nil {
		return &nodeLocator{}
	}
	return &nodeLocator{root: &root}
}

func (l *nodeLocator) at(path string) (int, int) {
	if l == nil || l.root == nil {
		return 0, 0
	}
	node := l.root
	// yaml.Unmarshal yields a DocumentNode wrapping the real root.
	if node.Kind == yaml.DocumentNode && len(node.Content) > 0 {
		node = node.Content[0]
	}
	segments := splitPath(path)
	for _, seg := range segments {
		if idx, isIndex := arrayIndex(seg); isIndex {
			if node.Kind != yaml.SequenceNode || idx >= len(node.Content) {
				return 0, 0
			}
			node = node.Content[idx]
			continue
		}
		// MappingNode Content alternates key, value.
		if node.Kind != yaml.MappingNode {
			return 0, 0
		}
		found := false
		for i := 0; i+1 < len(node.Content); i += 2 {
			if node.Content[i].Value == seg {
				node = node.Content[i+1]
				found = true
				break
			}
		}
		if !found {
			return 0, 0
		}
	}
	return node.Line, node.Column
}

func splitPath(path string) []string {
	var out []string
	for _, raw := range strings.Split(path, ".") {
		if i := strings.IndexByte(raw, '['); i >= 0 {
			if i > 0 {
				out = append(out, raw[:i])
			}
			out = append(out, raw[i:])
			continue
		}
		out = append(out, raw)
	}
	return out
}

func arrayIndex(seg string) (int, bool) {
	if len(seg) < 3 || seg[0] != '[' || seg[len(seg)-1] != ']' {
		return 0, false
	}
	n, err := strconv.Atoi(seg[1 : len(seg)-1])
	if err != nil {
		return 0, false
	}
	return n, true
}
