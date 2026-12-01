package cleanse

type CellResult struct {
	Column string
	Out    string
	Act    Action
}

type CompiledRuleset interface {
	ApplyRow(row Row) []CellResult
	Columns() []string
}

type compiledRule struct {
	column    string
	transform Transform
}

type compiledRuleset struct {
	rules []compiledRule
	cols  []string
}

func (c compiledRuleset) Columns() []string { return c.cols }

func Compile(rs Ruleset, refs ReferenceResolver) (CompiledRuleset, error) {
	out := make([]compiledRule, 0, len(rs.Rules))
	for _, r := range rs.Rules {
		transform, err := compile(r, refs)
		if err != nil {
			return nil, err
		}
		out = append(out, compiledRule{column: r.Column, transform: transform})
	}
	return compiledRuleset{rules: out, cols: rs.Columns()}, nil
}

func (c compiledRuleset) ApplyRow(row Row) []CellResult {
	work := make(Row, len(row))
	for k, v := range row {
		work[k] = v
	}
	results := make([]CellResult, 0, len(c.rules))
	for _, rule := range c.rules {
		out, act, err := rule.transform.Apply(work, rule.column)
		if err != nil {
			act = ActionQuarantine
			out = work[rule.column]
		} else if act == ActionChanged {
			work[rule.column] = out
		}
		results = append(results, CellResult{Column: rule.column, Out: out, Act: act})
	}
	return results
}
