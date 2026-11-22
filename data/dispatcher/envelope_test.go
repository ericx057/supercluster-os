package dispatcher

import (
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestOpString(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   Op
		want string
	}{
		{"unspecified", OpUnspecified, "unspecified"},
		{"query", OpQuery, "query"},
		{"mutate", OpMutate, "mutate"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("Op(%d).String() = %q want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestRequestValidate(t *testing.T) {
	t.Parallel()
	goodQuery := func() *core.Query {
		return &core.Query{
			Source:    "s1",
			Operation: core.OperationSelect,
			Target:    "tbl",
			Filter: core.FilterDoc{
				Root: core.FilterNode{Op: core.FilterOpEq, Field: "id", Values: []core.FilterValue{
					core.NewInt64FilterValue(7),
				}},
			},
		}
	}
	goodMutation := func() *core.Mutation {
		return &core.Mutation{
			Source: "s1",
			Verb:   core.MutationVerbInsert,
			Target: "tbl",
		}
	}
	type tcase struct {
		name     string
		req      Request
		wantOK   bool
		wantCode core.ErrorCode
	}
	cases := []tcase{
		{
			name:   "happy_query",
			req:    Request{Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1", Query: goodQuery()},
			wantOK: true,
		},
		{
			name:   "happy_mutate",
			req:    Request{Op: OpMutate, Tenant: "t1", Principal: "p1", SourceID: "s1", Mutation: goodMutation()},
			wantOK: true,
		},
		{
			name:     "empty_tenant",
			req:      Request{Op: OpQuery, Tenant: "", Principal: "p1", SourceID: "s1", Query: goodQuery()},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "whitespace_tenant",
			req:      Request{Op: OpQuery, Tenant: "   ", Principal: "p1", SourceID: "s1", Query: goodQuery()},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "empty_principal",
			req:      Request{Op: OpQuery, Tenant: "t1", Principal: "", SourceID: "s1", Query: goodQuery()},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "empty_source",
			req:      Request{Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "", Query: goodQuery()},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "op_unspecified",
			req:      Request{Op: OpUnspecified, Tenant: "t1", Principal: "p1", SourceID: "s1"},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "query_nil",
			req:      Request{Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1", Query: nil},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "query_and_mutation_set",
			req:      Request{Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1", Query: goodQuery(), Mutation: goodMutation()},
			wantCode: core.INVALID_QUERY,
		},
		{
			name: "query_filter_unspecified",
			req: Request{Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1", Query: &core.Query{
				Source:    "s1",
				Operation: core.OperationSelect,
				Target:    "tbl",
				Filter:    core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpUnspecified}},
			}},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "mutate_nil",
			req:      Request{Op: OpMutate, Tenant: "t1", Principal: "p1", SourceID: "s1", Mutation: nil},
			wantCode: core.INVALID_QUERY,
		},
		{
			name:     "mutate_and_query_set",
			req:      Request{Op: OpMutate, Tenant: "t1", Principal: "p1", SourceID: "s1", Mutation: goodMutation(), Query: goodQuery()},
			wantCode: core.INVALID_QUERY,
		},
		{
			name: "mutate_verb_unspecified",
			req: Request{Op: OpMutate, Tenant: "t1", Principal: "p1", SourceID: "s1", Mutation: &core.Mutation{
				Source: "s1",
				Verb:   core.MutationVerbUnspecified,
				Target: "tbl",
			}},
			wantCode: core.INVALID_QUERY,
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.req.Validate()
			if tc.wantOK {
				if err != nil {
					t.Fatalf("Validate(%s): unexpected err %v", tc.name, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate(%s): want error, got nil", tc.name)
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("Validate(%s): err is %T, want *core.Error", tc.name, err)
			}
			if ce.Code != tc.wantCode {
				t.Fatalf("Validate(%s): code = %v want %v", tc.name, ce.Code, tc.wantCode)
			}
		})
	}
}

func TestRequestHashPrefix(t *testing.T) {
	t.Parallel()
	req := Request{
		Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1",
		Query: &core.Query{Source: "s1", Operation: core.OperationSelect, Target: "tbl"},
	}
	h := req.Hash()
	if !strings.HasPrefix(h, "sha256:") {
		t.Fatalf("Hash = %q, want sha256: prefix", h)
	}
}

func TestRequestHashDeterministic(t *testing.T) {
	t.Parallel()
	mk := func() Request {
		return Request{
			Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1",
			Query: &core.Query{Source: "s1", Operation: core.OperationSelect, Target: "tbl"},
		}
	}
	a := mk().Hash()
	b := mk().Hash()
	if a != b {
		t.Fatalf("non-deterministic hash: %q vs %q", a, b)
	}
}

func TestRequestHashDistinguishesPayload(t *testing.T) {
	t.Parallel()
	base := func(target string) Request {
		return Request{
			Op: OpQuery, Tenant: "t1", Principal: "p1", SourceID: "s1",
			Query: &core.Query{Source: "s1", Operation: core.OperationSelect, Target: target},
		}
	}
	if base("a").Hash() == base("b").Hash() {
		t.Fatalf("hash collision on differing Target")
	}
}

func TestRequestHashHandlesUnspecified(t *testing.T) {
	t.Parallel()
	r := Request{Op: OpUnspecified, Tenant: "t1", Principal: "p1", SourceID: "s1"}
	h := r.Hash()
	if !strings.HasPrefix(h, "sha256:") {
		t.Fatalf("Hash(unspecified) = %q, want sha256: prefix", h)
	}
}

func TestRequestTargetAndOperationName(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		req       Request
		wantTgt   string
		wantOpStr string
	}{
		{
			name:      "query_select",
			req:       Request{Op: OpQuery, Query: &core.Query{Operation: core.OperationSelect, Target: "tbl"}},
			wantTgt:   "tbl",
			wantOpStr: "select",
		},
		{
			name:      "mutate_insert",
			req:       Request{Op: OpMutate, Mutation: &core.Mutation{Verb: core.MutationVerbInsert, Target: "tbl"}},
			wantTgt:   "tbl",
			wantOpStr: "insert",
		},
		{
			name:      "query_unspecified_inner",
			req:       Request{Op: OpQuery, Query: &core.Query{Operation: core.OperationUnspecified, Target: "tbl"}},
			wantTgt:   "tbl",
			wantOpStr: "query",
		},
		{
			name:      "mutate_unspecified_inner",
			req:       Request{Op: OpMutate, Mutation: &core.Mutation{Verb: core.MutationVerbUnspecified, Target: "tbl"}},
			wantTgt:   "tbl",
			wantOpStr: "mutate",
		},
		{
			name:      "op_unspecified",
			req:       Request{Op: OpUnspecified},
			wantTgt:   "",
			wantOpStr: "unspecified",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.req.Target(); got != tc.wantTgt {
				t.Fatalf("Target = %q want %q", got, tc.wantTgt)
			}
			if got := tc.req.OperationName(); got != tc.wantOpStr {
				t.Fatalf("OperationName = %q want %q", got, tc.wantOpStr)
			}
		})
	}
}
