package graphql

import (
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func nested(depth int) string {
	if depth <= 0 {
		return "query Q { a }"
	}
	var b strings.Builder
	b.WriteString("query Q { a")
	for i := 1; i < depth; i++ {
		b.WriteString(" { b")
	}
	for i := 1; i < depth; i++ {
		b.WriteString(" }")
	}
	b.WriteString(" }")
	return b.String()
}

func chain(depth int) string {
	if depth <= 0 {
		return "{ a }"
	}
	var b strings.Builder
	b.WriteString("{ a")
	for i := 1; i < depth; i++ {
		b.WriteString(" { b")
	}
	for i := 1; i < depth; i++ {
		b.WriteString(" }")
	}
	b.WriteString(" }")
	return b.String()
}

const introspectionQuery = `query IntrospectionQuery {
  __schema {
    queryType { name }
    mutationType { name }
    subscriptionType { name }
    types {
      kind
      name
      fields(includeDeprecated: true) {
        name
        args { name }
        type { name }
      }
    }
  }
}`

func TestCheck_NonPositiveBoundsRejected(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		b    Bounds
	}{
		{"depth_zero", Bounds{DepthMax: 0, ComplexityMax: 1000}},
		{"depth_negative", Bounds{DepthMax: -1, ComplexityMax: 1000}},
		{"complexity_zero", Bounds{DepthMax: 10, ComplexityMax: 0}},
		{"complexity_negative", Bounds{DepthMax: 10, ComplexityMax: -42}},
		{"both_zero", Bounds{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := Check("query Q { a }", tc.b)
			expectErr(t, err, "graphql_guard_bounds_invalid")
		})
	}
}

func TestCheck_EmptyDocumentRejected(t *testing.T) {
	t.Parallel()
	err := Check("", defaultBounds())
	expectErr(t, err, "graphql_guard_document_empty")
	err2 := Check("   \n\t  ", defaultBounds())
	expectErr(t, err2, "graphql_guard_document_empty")
}

func TestCheck_UnparseableDocumentRejected(t *testing.T) {
	t.Parallel()
	cases := []string{
		"{",
		"query Foo { field",
		"this is not graphql",
		"query Q { a(arg: ) }",
	}
	for _, doc := range cases {
		t.Run(doc, func(t *testing.T) {
			err := Check(doc, defaultBounds())
			expectErr(t, err, "graphql_guard_document_parse")
		})
	}
}

func TestCheck_DocumentWithoutOperationRejected(t *testing.T) {
	t.Parallel()
	err := Check("fragment F on Type { id }", defaultBounds())
	expectErr(t, err, "graphql_guard_no_operation")
}

func TestCheck_SingleFieldOk(t *testing.T) {
	t.Parallel()
	if err := Check("query Q { a }", defaultBounds()); err != nil {
		t.Fatalf("want nil; got %v", err)
	}
}

func TestCheck_StandardFiveDeepPasses(t *testing.T) {
	t.Parallel()
	if err := Check(nested(5), defaultBounds()); err != nil {
		t.Fatalf("five-deep should pass default; got %v", err)
	}
}

func TestCheck_StandardFiveDeepRejectsTightDepth(t *testing.T) {
	t.Parallel()
	err := Check(nested(5), Bounds{DepthMax: 4, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func TestCheck_FirstArgumentMultiplies(t *testing.T) {
	t.Parallel()
	doc := `query Q { users(first: 100) { id name } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 300}); err != nil {
		t.Fatalf("want ok at 300; got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 299}); err == nil {
		t.Fatalf("want complexity_exceeded; got nil")
	} else {
		expectErr(t, err, "graphql_guard_complexity_exceeded")
	}
}

func TestCheck_LimitArgumentMultiplies(t *testing.T) {
	t.Parallel()
	doc := `query Q { items(limit: 50) { id name } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 150}); err != nil {
		t.Fatalf("want ok at 150; got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 149}); err == nil {
		t.Fatalf("want complexity_exceeded; got nil")
	}
}

func TestCheck_LastArgumentMultiplies(t *testing.T) {
	t.Parallel()
	doc := `query Q { posts(last: 10) { id } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 20}); err != nil {
		t.Fatalf("want ok at 20; got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 19}); err == nil {
		t.Fatalf("want complexity_exceeded; got nil")
	}
}

func TestCheck_MultiplierCapAt10000(t *testing.T) {
	t.Parallel()
	doc := `query Q { items(limit: 999999) { id } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 20000}); err != nil {
		t.Fatalf("want ok at exactly 20000 (cap proves multiplier was clamped); got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 19999}); err == nil {
		t.Fatalf("want complexity_exceeded just below cap; got nil")
	}
}

func TestCheck_NonLiteralMultiplierTreatedAsOne(t *testing.T) {
	t.Parallel()
	doc := `query Q($count: Int!) { items(first: $count) { id } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 2}); err != nil {
		t.Fatalf("want ok at 2; got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 1}); err == nil {
		t.Fatalf("want complexity_exceeded at 1; got nil")
	}
}

func TestCheck_NonIntegerLiteralMultiplierIsOne(t *testing.T) {
	t.Parallel()
	doc := `query Q { items(first: "all") { id } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 2}); err != nil {
		t.Fatalf("want ok at 2; got %v", err)
	}
}

func TestCheck_NegativeOrZeroLimitIsOne(t *testing.T) {
	t.Parallel()
	docs := []string{
		`query Q { items(first: 0) { id } }`,
		`query Q { items(first: -5) { id } }`,
	}
	for _, d := range docs {
		t.Run(d, func(t *testing.T) {
			if err := Check(d, Bounds{DepthMax: 10, ComplexityMax: 2}); err != nil {
				t.Fatalf("want ok at 2 for %q; got %v", d, err)
			}
		})
	}
}

func TestCheck_FragmentSpreadFollowed(t *testing.T) {
	t.Parallel()
	doc := `query Q { user { ...F } }
fragment F on User { id name }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 3}); err != nil {
		t.Fatalf("want ok at 3; got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 2}); err == nil {
		t.Fatalf("want complexity_exceeded at 2; got nil")
	}
}

func TestCheck_InlineFragmentFollowed(t *testing.T) {
	t.Parallel()
	doc := `query Q { entity { ... on User { id } ... on Post { title body } } }`
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 4}); err != nil {
		t.Fatalf("want ok at 4; got %v", err)
	}
	if err := Check(doc, Bounds{DepthMax: 10, ComplexityMax: 3}); err == nil {
		t.Fatalf("want complexity_exceeded at 3; got nil")
	}
}

func TestCheck_FragmentCycleRejected(t *testing.T) {
	t.Parallel()
	doc := `query Q { user { ...A } }
fragment A on User { id ...B }
fragment B on User { name ...A }`
	err := Check(doc, defaultBounds())
	expectErr(t, err, "graphql_guard_fragment_cycle")
}

func TestCheck_InlineFragmentDepthCounted(t *testing.T) {
	t.Parallel()
	doc := `query Q { entity { ... on User { profile { city { name } } } } }`
	if err := Check(doc, Bounds{DepthMax: 4, ComplexityMax: 1000}); err != nil {
		t.Fatalf("depth 4 must pass; got %v", err)
	}
	err := Check(doc, Bounds{DepthMax: 3, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func TestCheck_FragmentSpreadDepthCounted(t *testing.T) {
	t.Parallel()
	doc := `query Q { user { ...F } }
fragment F on User { profile { city { name } } }`
	if err := Check(doc, Bounds{DepthMax: 4, ComplexityMax: 1000}); err != nil {
		t.Fatalf("depth 4 must pass; got %v", err)
	}
	err := Check(doc, Bounds{DepthMax: 3, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func TestCheck_InlineFragmentNestedCyclePropagates(t *testing.T) {
	t.Parallel()
	doc := `query Q { entity { ... on User { ...A } } }
fragment A on User { ...B }
fragment B on User { ...A }`
	err := Check(doc, defaultBounds())
	expectErr(t, err, "graphql_guard_fragment_cycle")
}

func TestCheck_UnknownFragmentSpreadIgnored(t *testing.T) {
	t.Parallel()
	doc := `query Q { user { ...Missing } }`
	if err := Check(doc, defaultBounds()); err != nil {
		t.Fatalf("want ok with missing fragment spread; got %v", err)
	}
}

func TestCheck_IntrospectionPassesDefaults(t *testing.T) {
	t.Parallel()
	if err := Check(introspectionQuery, defaultBounds()); err != nil {
		t.Fatalf("introspection must fit default bounds; got %v", err)
	}
}

func TestCheck_DepthBoundaryEqual(t *testing.T) {
	t.Parallel()
	if err := Check(chain(7), Bounds{DepthMax: 7, ComplexityMax: 1000}); err != nil {
		t.Fatalf("depth == max must pass; got %v", err)
	}
}

func TestCheck_DepthBoundaryPlusOne(t *testing.T) {
	t.Parallel()
	err := Check(chain(8), Bounds{DepthMax: 7, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func TestCheck_ComplexityBoundaryEqual(t *testing.T) {
	t.Parallel()
	if err := Check(chain(7), Bounds{DepthMax: 10, ComplexityMax: 7}); err != nil {
		t.Fatalf("complexity == max must pass; got %v", err)
	}
}

func TestCheck_ComplexityBoundaryPlusOne(t *testing.T) {
	t.Parallel()
	err := Check(chain(7), Bounds{DepthMax: 10, ComplexityMax: 6})
	expectErr(t, err, "graphql_guard_complexity_exceeded")
}

func TestCheck_MultipleOperationsWalkBoth(t *testing.T) {
	t.Parallel()
	doc := `query A { a }
query B { x { y { z } } }`
	if err := Check(doc, Bounds{DepthMax: 3, ComplexityMax: 1000}); err != nil {
		t.Fatalf("depth 3 must pass; got %v", err)
	}
	err := Check(doc, Bounds{DepthMax: 2, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func TestCheckOperations_EmptySlicePasses(t *testing.T) {
	t.Parallel()
	if err := CheckOperations(nil, defaultBounds()); err != nil {
		t.Fatalf("nil slice must pass; got %v", err)
	}
	if err := CheckOperations([]Operation{}, defaultBounds()); err != nil {
		t.Fatalf("empty slice must pass; got %v", err)
	}
}

func TestCheckOperations_AllOk(t *testing.T) {
	t.Parallel()
	ops := []Operation{
		{Name: "A", Document: "query A { a }", Kind: OperationQuery},
		{Name: "B", Document: "query B { b { c } }", Kind: OperationQuery},
	}
	if err := CheckOperations(ops, defaultBounds()); err != nil {
		t.Fatalf("want nil; got %v", err)
	}
}

func TestCheckOperations_FirstViolationReturned(t *testing.T) {
	t.Parallel()
	ops := []Operation{
		{Name: "Good", Document: "query G { g }", Kind: OperationQuery},
		{Name: "Bad", Document: chain(20), Kind: OperationQuery},
	}
	err := CheckOperations(ops, Bounds{DepthMax: 10, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func TestCheckOperations_BoundsInvalidShortCircuits(t *testing.T) {
	t.Parallel()
	ops := []Operation{
		{Name: "G", Document: "query G { g }", Kind: OperationQuery},
	}
	err := CheckOperations(ops, Bounds{DepthMax: 0, ComplexityMax: 1000})
	expectErr(t, err, "graphql_guard_bounds_invalid")
}

func TestCheck_DepthCheckedBeforeComplexity(t *testing.T) {
	t.Parallel()
	doc := chain(15)
	err := Check(doc, Bounds{DepthMax: 5, ComplexityMax: 1})
	expectErr(t, err, "graphql_guard_depth_exceeded")
}

func defaultBounds() Bounds {
	return Bounds{DepthMax: 10, ComplexityMax: 1000}
}

func expectErr(t *testing.T, err *core.Error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want %s; got nil", want)
	}
	if err.Code != core.INVALID_QUERY {
		t.Fatalf("want code INVALID_QUERY; got %v", err.Code)
	}
	if err.Message != want {
		t.Fatalf("want token %q; got %q", want, err.Message)
	}
}
