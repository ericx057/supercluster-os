package graphql

import (
	"encoding/json"
	"sort"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Registry is immutable after NewRegistry, so concurrent reads need no lock.
type Registry struct {
	byName map[string]Operation
	names  []string
}

func NewRegistry(ops []Operation) (*Registry, *core.Error) {
	r := &Registry{
		byName: make(map[string]Operation, len(ops)),
		names:  make([]string, 0, len(ops)),
	}
	for _, op := range ops {
		if _, dup := r.byName[op.Name]; dup {
			return nil, core.New(core.INVALID_QUERY, "graphql_registry_duplicate")
		}
		r.byName[op.Name] = op
		r.names = append(r.names, op.Name)
	}
	sort.Strings(r.names)
	return r, nil
}

func (r *Registry) Resolve(name string) (Operation, *core.Error) {
	if name == "" {
		return Operation{}, core.New(core.INVALID_QUERY, "graphql_operation_unknown")
	}
	op, ok := r.byName[name]
	if !ok {
		return Operation{}, core.New(core.INVALID_QUERY, "graphql_operation_unknown")
	}
	return op, nil
}

func (r *Registry) Kind(name string) (OperationKind, *core.Error) {
	op, err := r.Resolve(name)
	if err != nil {
		return "", err
	}
	return op.Kind, nil
}

func (r *Registry) Names() []string {
	out := make([]string, len(r.names))
	copy(out, r.names)
	return out
}

type wireBody struct {
	Query         string         `json:"query"`
	OperationName string         `json:"operationName"`
	Variables     map[string]any `json:"variables,omitempty"`
}

func BuildBody(op Operation, vars map[string]core.FilterValue) ([]byte, *core.Error) {
	if err := rejectUnknownVars(op, vars); err != nil {
		return nil, err
	}
	wire, err := encodeVars(op, vars)
	if err != nil {
		return nil, err
	}
	body := wireBody{
		Query:         op.Document,
		OperationName: op.Name,
		Variables:     wire,
	}
	out, mErr := json.Marshal(body)
	if mErr != nil {
		return nil, core.New(core.INVALID_QUERY, "graphql_body_marshal")
	}
	return out, nil
}

func rejectUnknownVars(op Operation, vars map[string]core.FilterValue) *core.Error {
	for name := range vars {
		if _, ok := op.Variables[name]; !ok {
			return core.New(core.INVALID_QUERY, "graphql_variable_unknown")
		}
	}
	return nil
}

func encodeVars(op Operation, vars map[string]core.FilterValue) (map[string]any, *core.Error) {
	if len(op.Variables) == 0 {
		return nil, nil
	}
	out := make(map[string]any, len(op.Variables))
	for name, spec := range op.Variables {
		want, ok := typeKind(spec.Type)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "graphql_variable_type_unsupported")
		}
		val, supplied := vars[name]
		if !supplied {
			if spec.Required {
				return nil, core.New(core.INVALID_QUERY, "graphql_variable_missing")
			}
			continue
		}
		if val.Kind() != want {
			return nil, core.New(core.INVALID_QUERY, "graphql_variable_type_mismatch")
		}
		plain, ok := core.UnwrapPlaintext(val)
		if !ok {
			return nil, core.New(core.INVALID_QUERY, "graphql_variable_redacted")
		}
		out[name] = plain
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// Lists, custom scalars and enums return ok=false; a trailing ! is ignored.
func typeKind(t string) (core.FilterKind, bool) {
	if len(t) > 0 && t[0] == '[' {
		return 0, false
	}
	if len(t) > 0 && t[len(t)-1] == '!' {
		t = t[:len(t)-1]
	}
	switch t {
	case "Int":
		return core.FilterKindInt64, true
	case "Float":
		return core.FilterKindFloat64, true
	case "String", "ID":
		return core.FilterKindString, true
	case "Boolean":
		return core.FilterKindBool, true
	default:
		return 0, false
	}
}
