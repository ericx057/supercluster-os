package federation

import (
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// narrow pushes predicates on known fields and returns the rest as residuals.
// AND distributes; other logical nodes push only when every child is pushable.
func narrow(t Target, obj core.SchemaObject) (pushed core.Query, residual []core.FilterNode) {
	base := core.Query{
		Source:     t.Source,
		Target:     obj.Name,
		Operation:  core.OperationSelect,
		Projection: t.Fields,
	}

	if t.Predicates.Root.Op == core.FilterOpUnspecified {
		return base, nil
	}

	fields := make(map[string]bool, len(obj.Columns))
	for _, c := range obj.Columns {
		fields[c.Name] = true
	}

	pushedRoot, res := splitNode(t.Predicates.Root, fields)
	base.Filter = core.FilterDoc{Root: pushedRoot}
	return base, res
}

func splitNode(node core.FilterNode, fields map[string]bool) (core.FilterNode, []core.FilterNode) {
	if len(node.Children) == 0 {
		if fields[node.Field] {
			return node, nil
		}
		return core.FilterNode{}, []core.FilterNode{node}
	}

	if node.Op == core.FilterOpAnd {
		var pushable []core.FilterNode
		var residual []core.FilterNode
		for _, child := range node.Children {
			p, r := splitNode(child, fields)
			if p.Op != core.FilterOpUnspecified {
				pushable = append(pushable, p)
			}
			residual = append(residual, r...)
		}
		var pushedRoot core.FilterNode
		switch len(pushable) {
		case 0:
		case 1:
			pushedRoot = pushable[0]
		default:
			pushedRoot = core.FilterNode{Op: core.FilterOpAnd, Children: pushable}
		}
		return pushedRoot, residual
	}

	for _, child := range node.Children {
		_, r := splitNode(child, fields)
		if len(r) > 0 {
			return core.FilterNode{}, []core.FilterNode{node}
		}
	}
	return node, nil
}
