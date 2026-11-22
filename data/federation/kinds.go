package federation

import (
	"maps"

	"github.com/ericx057/supercluster-dataplane/data/result"
)

func cloneOriginKinds(in map[RecordOrigin]map[string]result.ColumnKind) map[RecordOrigin]map[string]result.ColumnKind {
	if in == nil {
		return nil
	}
	out := make(map[RecordOrigin]map[string]result.ColumnKind, len(in))
	for o, k := range in {
		out[o] = maps.Clone(k)
	}
	return out
}

// originKinds is recordKinds per target of a multi-target union; nil for a join or a single target.
func originKinds(legs []legRows, links int) map[RecordOrigin]map[string]result.ColumnKind {
	if links != 0 || len(legs) < 2 {
		return nil
	}
	// Two targets on one object share an origin, so their rows pool, as their records do.
	groups := map[RecordOrigin][]legRows{}
	for _, lr := range legs {
		o := RecordOrigin{Source: lr.Source, Object: lr.Object}
		groups[o] = append(groups[o], lr)
	}
	out := make(map[RecordOrigin]map[string]result.ColumnKind, len(groups))
	for o, g := range groups {
		out[o] = recordKinds(g, "")
	}
	return out
}

// recordKinds maps each merged record key to its column kind; a key seen with two kinds is KindString.
// A same-source join prefixes both legs alike, so its keys are ambiguous and it reports nil.
func recordKinds(legs []legRows, rightSource string) map[string]result.ColumnKind {
	onRight := 0
	for _, lr := range legs {
		if rightSource != "" && lr.Source == rightSource {
			onRight++
		}
	}
	if onRight > 1 {
		return nil
	}
	out := map[string]result.ColumnKind{}
	for _, lr := range legs {
		prefix := ""
		if rightSource != "" && lr.Source == rightSource {
			prefix = rightSource + joinedColumnSeparator
		}
		for _, row := range lr.Rows {
			for _, col := range row.Columns {
				if col.Value.IsNull || col.Kind == result.KindNull {
					continue
				}
				key := prefix + col.Name
				if prev, seen := out[key]; seen && prev != col.Kind {
					out[key] = result.KindString
					continue
				}
				out[key] = col.Kind
			}
		}
	}
	return out
}
