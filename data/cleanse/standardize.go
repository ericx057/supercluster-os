package cleanse

type standardizeTransform struct {
	setID string
	refs  ReferenceResolver
}

func (s standardizeTransform) Apply(row Row, column string) (string, Action, error) {
	in := row[column]
	if in == "" {
		return in, ActionUnchanged, nil
	}
	canonical, ok, err := s.refs.Resolve(s.setID, in)
	if err != nil {
		return in, ActionUnchanged, err
	}
	if !ok {
		return in, ActionUnchanged, nil
	}
	return canonical, changedAction(in, canonical), nil
}
