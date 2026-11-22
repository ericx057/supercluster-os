package policy_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var aggregateWriteAllowlist = map[string]string{
	"data/policy/approvals.go":   "deep copy of an existing Aggregation, not a new one",
	"data/federation/execute.go": "the aggregation federation executes; MinGroupEstimate is always -1",
}

func TestOperationAggregateHasNoCallerFacingWriter(t *testing.T) {
	root := repoRoot(t)
	dataDir := filepath.Join(root, "data")

	var offenders []string
	err := filepath.Walk(dataDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(rel)
		if _, ok := aggregateWriteAllowlist[rel]; ok {
			return nil
		}

		fset := token.NewFileSet()
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			offenders = append(offenders, rel+": unparseable: "+perr.Error())
			return nil
		}

		if f.Name.Name != "policy" && !imports(f, policyImportPath) {
			return nil
		}

		ast.Inspect(f, func(n ast.Node) bool {
			switch node := n.(type) {
			case *ast.CompositeLit:
				if !isOperationType(node.Type) {
					return true
				}
				for _, elt := range node.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "Aggregate" {
						offenders = append(offenders, rel+":"+posLine(fset, kv.Pos())+" (Operation composite literal)")
					}
				}
			case *ast.AssignStmt:
				for _, lhs := range node.Lhs {
					if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "Aggregate" {
						offenders = append(offenders, rel+":"+posLine(fset, sel.Pos())+" (assignment)")
					}
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}

	if len(offenders) > 0 {
		t.Fatalf(`Operation.Aggregate is written outside the allow-list:

  %s

policy/types.go declares that this field is never populated from a
caller's stated intent, and a k-anonymity decider spends it: an
Aggregation whose MinGroupEstimate meets the configured k buys a ONE
TIER discount on the sensitivity of the request. There is no result-side
verification anywhere in the tree, so an overstated estimate is never
caught — the number is believed.

If you are writing the planner this field is reserved for, the estimate
must be derived INSIDE the trust boundary from the query plan, never
read off the request, and this file's allow-list is where you record
that with a reason. If you are decoding a request, you must not set it.`,
			strings.Join(offenders, "\n  "))
	}
}

const policyImportPath = `"github.com/ericx057/supercluster-dataplane/data/policy"`

func imports(f *ast.File, path string) bool {
	for _, spec := range f.Imports {
		if spec.Path != nil && spec.Path.Value == path {
			return true
		}
	}
	return false
}

func isOperationType(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.Name == "Operation"
	case *ast.SelectorExpr:
		pkg, ok := t.X.(*ast.Ident)
		return ok && pkg.Name == "policy" && t.Sel.Name == "Operation"
	}
	return false
}

func posLine(fset *token.FileSet, p token.Pos) string {
	return strings.TrimPrefix(fset.Position(p).String(), fset.Position(p).Filename+":")
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod found above the test's working directory")
		}
		dir = parent
	}
}

func TestAggregateAllowlistEntriesStillExist(t *testing.T) {
	root := repoRoot(t)
	for rel, reason := range aggregateWriteAllowlist {
		if reason == "" {
			t.Errorf("%s is allow-listed with no reason", rel)
		}
		if _, err := os.Stat(filepath.Join(root, rel)); err != nil {
			t.Errorf("allow-listed file %s no longer exists; remove the entry rather than leaving it to cover a future file of the same name", rel)
		}
	}
}
