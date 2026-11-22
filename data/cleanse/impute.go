package cleanse

type imputeTransform struct {
	defaultValue string
	fromColumn   string
}

func (im imputeTransform) Apply(row Row, column string) (string, Action, error) {
	in := row[column]
	if in != "" {
		return in, ActionUnchanged, nil
	}
	fill := im.defaultValue
	if im.fromColumn != "" {
		if v := row[im.fromColumn]; v != "" {
			fill = v
		}
	}
	if fill == "" {
		return in, ActionUnchanged, nil
	}
	return fill, ActionChanged, nil
}
