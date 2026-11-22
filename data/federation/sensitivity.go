package federation

import (
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

// AccessSensitivity is the max tier over everything a touches. An empty column
// set or Table is the widest grant. Anything named but not introspected is RESTRICTED.
func AccessSensitivity(src catalog.SourceSchema, a parcel.Access, unannotated core.Sensitivity) core.Sensitivity {
	if src.Source != a.Source {
		return core.SensitivityRestricted
	}

	objects := src.Objects
	if a.Table != "" {
		objects = nil
		for _, obj := range src.Objects {
			if obj.Name != a.Table {
				continue
			}
			// Do not break on the first match: same-named objects in different schemas are
			// indistinguishable here, so take the max over all of them.
			objects = append(objects, obj)
		}
	}
	// Zero elements is unclassifiable and must not fall through to PUBLIC.
	if len(objects) == 0 {
		return core.SensitivityRestricted
	}

	worst := core.SensitivityPublic
	for _, obj := range objects {
		worst = higher(worst, tierOf(obj.Annotation, unannotated))

		// Predicates are classified too: filtering on a restricted column discloses its
		// values through row presence.
		for _, name := range filterFields(a.Filter) {
			c := columnNamed(obj, name)
			if c == nil {
				return core.SensitivityRestricted
			}
			worst = higher(worst, tierOf(c.Annotation, unannotated))
		}

		if len(a.Columns) == 0 {
			// An object with no introspected columns is unclassifiable under an
			// unrestricted projection.
			if len(obj.Columns) == 0 {
				return core.SensitivityRestricted
			}
			for _, c := range obj.Columns {
				worst = higher(worst, tierOf(c.Annotation, unannotated))
			}
			continue
		}
		for _, name := range a.Columns {
			c := columnNamed(obj, name)
			if c == nil {
				return core.SensitivityRestricted
			}
			worst = higher(worst, tierOf(c.Annotation, unannotated))
		}
	}
	return worst
}

func filterFields(d core.FilterDoc) []string {
	var out []string
	var walk func(n core.FilterNode)
	walk = func(n core.FilterNode) {
		if n.Field != "" {
			out = append(out, n.Field)
		}
		for _, c := range n.Children {
			walk(c)
		}
	}
	walk(d.Root)
	return out
}

// tierOf: a nil Annotation takes the caller's default, never PUBLIC.
func tierOf(ann *core.Annotation, unannotated core.Sensitivity) core.Sensitivity {
	if ann == nil {
		return unannotated
	}
	return ann.Sensitivity
}

func higher(a, b core.Sensitivity) core.Sensitivity {
	if b.AtLeast(a) {
		return b
	}
	return a
}

func columnNamed(obj core.SchemaObject, name string) *core.SchemaColumn {
	for i := range obj.Columns {
		if obj.Columns[i].Name == name {
			return &obj.Columns[i]
		}
	}
	return nil
}
