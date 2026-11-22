package cleanse

type Action int

const (
	ActionUnchanged Action = iota
	ActionChanged
	ActionQuarantine
)

func (a Action) String() string {
	switch a {
	case ActionChanged:
		return "changed"
	case ActionQuarantine:
		return "quarantine"
	default:
		return "unchanged"
	}
}

type Row map[string]string

// Apply must not mutate row.
type Transform interface {
	Apply(row Row, column string) (out string, act Action, err error)
}

func changedAction(in, out string) Action {
	if in != out {
		return ActionChanged
	}
	return ActionUnchanged
}
