package graphql

import (
	"strconv"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"
)

// Caps first/last/limit literals so a hostile document cannot overflow complexity.
const multiplierCap = 10000

// DepthMax and ComplexityMax are inclusive.
type Bounds struct {
	DepthMax      int
	ComplexityMax int
}

func Check(document string, b Bounds) *core.Error {
	if b.DepthMax <= 0 || b.ComplexityMax <= 0 {
		return core.New(core.INVALID_QUERY, "graphql_guard_bounds_invalid")
	}
	if strings.TrimSpace(document) == "" {
		return core.New(core.INVALID_QUERY, "graphql_guard_document_empty")
	}
	doc, perr := parseDocument(document)
	if perr != nil {
		return perr
	}
	if len(doc.Operations) == 0 {
		return core.New(core.INVALID_QUERY, "graphql_guard_no_operation")
	}
	fragments := make(map[string]*ast.FragmentDefinition, len(doc.Fragments))
	for _, f := range doc.Fragments {
		fragments[f.Name] = f
	}
	for _, op := range doc.Operations {
		visiting := make(map[string]bool)
		depth, complexity, werr := walkSelectionSet(op.SelectionSet, fragments, visiting, 1)
		if werr != nil {
			return werr
		}
		if depth > b.DepthMax {
			return core.New(core.INVALID_QUERY, "graphql_guard_depth_exceeded")
		}
		if complexity > b.ComplexityMax {
			return core.New(core.INVALID_QUERY, "graphql_guard_complexity_exceeded")
		}
	}
	return nil
}

func CheckOperations(ops []Operation, b Bounds) *core.Error {
	if b.DepthMax <= 0 || b.ComplexityMax <= 0 {
		return core.New(core.INVALID_QUERY, "graphql_guard_bounds_invalid")
	}
	for _, op := range ops {
		if err := Check(op.Document, b); err != nil {
			return err
		}
	}
	return nil
}

// gqlparser messages can quote the input, so every parse failure maps to one token.
func parseDocument(document string) (*ast.QueryDocument, *core.Error) {
	doc, err := parser.ParseQuery(&ast.Source{Name: "guard", Input: document})
	if err != nil {
		return nil, core.New(core.INVALID_QUERY, "graphql_guard_document_parse")
	}
	return doc, nil
}

type fragMetrics struct {
	relDepth   int
	complexity int
}

func walkSelectionSet(
	set ast.SelectionSet,
	fragments map[string]*ast.FragmentDefinition,
	visiting map[string]bool,
	fieldDepth int,
) (int, int, *core.Error) {
	memo := make(map[string]fragMetrics)
	return walkSelectionSetMemo(set, fragments, visiting, memo, fieldDepth)
}

func satAdd(a, b int) int {
	const maxVal = int(^uint(0) >> 1)
	if a > maxVal-b {
		return maxVal
	}
	return a + b
}

func satMul(a, b int) int {
	const maxVal = int(^uint(0) >> 1)
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > maxVal/b {
		return maxVal
	}
	return a * b
}

func walkSelectionSetMemo(
	set ast.SelectionSet,
	fragments map[string]*ast.FragmentDefinition,
	visiting map[string]bool,
	memo map[string]fragMetrics,
	fieldDepth int,
) (int, int, *core.Error) {
	maxDepth := 0
	complexity := 0
	for _, sel := range set {
		switch s := sel.(type) {
		case *ast.Field:
			if fieldDepth > maxDepth {
				maxDepth = fieldDepth
			}
			childDepth, childComplexity, err := walkSelectionSetMemo(s.SelectionSet, fragments, visiting, memo, fieldDepth+1)
			if err != nil {
				return 0, 0, err
			}
			if childDepth > maxDepth {
				maxDepth = childDepth
			}
			mult := fieldMultiplier(s)
			complexity = satAdd(complexity, satMul(mult, satAdd(1, childComplexity)))
		case *ast.InlineFragment:
			childDepth, childComplexity, err := walkSelectionSetMemo(s.SelectionSet, fragments, visiting, memo, fieldDepth)
			if err != nil {
				return 0, 0, err
			}
			complexity = satAdd(complexity, childComplexity)
			if childDepth > maxDepth {
				maxDepth = childDepth
			}
		case *ast.FragmentSpread:
			frag, ok := fragments[s.Name]
			if !ok {
				continue
			}
			if visiting[s.Name] {
				return 0, 0, core.New(core.INVALID_QUERY, "graphql_guard_fragment_cycle")
			}
			if cached, hit := memo[s.Name]; hit {
				complexity = satAdd(complexity, cached.complexity)
				if cached.relDepth > 0 {
					absDepth := fieldDepth + cached.relDepth - 1
					if absDepth > maxDepth {
						maxDepth = absDepth
					}
				}
				continue
			}
			visiting[s.Name] = true
			childDepth, childComplexity, err := walkSelectionSetMemo(frag.SelectionSet, fragments, visiting, memo, 1)
			visiting[s.Name] = false
			if err != nil {
				return 0, 0, err
			}
			memo[s.Name] = fragMetrics{relDepth: childDepth, complexity: childComplexity}
			complexity = satAdd(complexity, childComplexity)
			if childDepth > 0 {
				absDepth := fieldDepth + childDepth - 1
				if absDepth > maxDepth {
					maxDepth = absDepth
				}
			}
		}
	}
	return maxDepth, complexity, nil
}

func fieldMultiplier(field *ast.Field) int {
	for _, name := range []string{"first", "last", "limit"} {
		arg := field.Arguments.ForName(name)
		if arg == nil || arg.Value == nil {
			continue
		}
		if arg.Value.Kind != ast.IntValue {
			continue
		}
		n, err := strconv.Atoi(arg.Value.Raw)
		if err != nil || n <= 0 {
			continue
		}
		if n > multiplierCap {
			return multiplierCap
		}
		return n
	}
	return 1
}
