package federation

import (
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

func col(name string, ann *core.Annotation) core.SchemaColumn {
	return core.SchemaColumn{Name: name, DataType: "text", Annotation: ann}
}

func annotated(s core.Sensitivity) *core.Annotation { return &core.Annotation{Sensitivity: s} }

func invoicesSource() catalog.SourceSchema {
	return catalog.SourceSchema{
		Source: "finance_db",
		Objects: []core.SchemaObject{{
			Name: "invoices",
			Kind: "table",
			Columns: []core.SchemaColumn{
				col("id", annotated(core.SensitivityPublic)),
				col("amount", annotated(core.SensitivityConfidential)),
				col("ssn", annotated(core.SensitivityRestricted)),
				col("memo", nil),
			},
		}},
	}
}

func TestAccessSensitivity(t *testing.T) {
	tests := []struct {
		name        string
		src         catalog.SourceSchema
		access      parcel.Access
		unannotated core.Sensitivity
		want        core.Sensitivity
	}{{
		name:        "max over projected columns",
		src:         invoicesSource(),
		access:      parcel.Access{Source: "finance_db", Table: "invoices", Columns: []string{"id", "amount"}},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityConfidential,
	}, {
		name:        "empty projection inherits the element max",
		src:         invoicesSource(),
		access:      parcel.Access{Source: "finance_db", Table: "invoices"},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityRestricted,
	}, {
		name: "empty projection over an all-public element is not the min",
		src: catalog.SourceSchema{Source: "finance_db", Objects: []core.SchemaObject{{
			Name:    "invoices",
			Columns: []core.SchemaColumn{col("id", annotated(core.SensitivityPublic)), col("tier", annotated(core.SensitivityConfidential))},
		}}},
		access:      parcel.Access{Source: "finance_db", Table: "invoices"},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityConfidential,
	}, {
		name:        "unannotated column takes the configured default",
		src:         invoicesSource(),
		access:      parcel.Access{Source: "finance_db", Table: "invoices", Columns: []string{"id", "memo"}},
		unannotated: core.SensitivityInternal,
		want:        core.SensitivityInternal,
	}, {
		name: "object tier floors a public projection",
		src: catalog.SourceSchema{Source: "finance_db", Objects: []core.SchemaObject{{
			Name:       "invoices",
			Annotation: annotated(core.SensitivityConfidential),
			Columns:    []core.SchemaColumn{col("id", annotated(core.SensitivityPublic))},
		}}},
		access:      parcel.Access{Source: "finance_db", Table: "invoices", Columns: []string{"id"}},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityConfidential,
	}, {
		name: "no table spans every object in the source",
		src: catalog.SourceSchema{Source: "finance_db", Objects: []core.SchemaObject{
			{Name: "invoices", Columns: []core.SchemaColumn{col("id", annotated(core.SensitivityPublic))}},
			{Name: "patients", Columns: []core.SchemaColumn{col("mrn", annotated(core.SensitivityRestricted))}},
		}},
		access:      parcel.Access{Source: "finance_db"},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityRestricted,
	}, {
		name:        "unknown object cannot be classified",
		src:         invoicesSource(),
		access:      parcel.Access{Source: "finance_db", Table: "ghost"},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityRestricted,
	}, {
		name:        "unknown column cannot be classified",
		src:         invoicesSource(),
		access:      parcel.Access{Source: "finance_db", Table: "invoices", Columns: []string{"id", "ghost"}},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityRestricted,
	}, {
		name:        "source with no objects cannot be classified",
		src:         catalog.SourceSchema{Source: "finance_db"},
		access:      parcel.Access{Source: "finance_db"},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityRestricted,
	}, {
		name: "projection for the wrong source cannot be classified",
		src: catalog.SourceSchema{Source: "finance_db", Objects: []core.SchemaObject{{
			Name:    "invoices",
			Columns: []core.SchemaColumn{col("id", annotated(core.SensitivityPublic))},
		}}},
		access:      parcel.Access{Source: "ehr_db", Table: "invoices", Columns: []string{"id"}},
		unannotated: core.SensitivityPublic,
		want:        core.SensitivityRestricted,
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := AccessSensitivity(tt.src, tt.access, tt.unannotated); got != tt.want {
				t.Fatalf("AccessSensitivity = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAccessSensitivity_IgnoresClassifierSuggestions(t *testing.T) {
	suggested := &core.Annotation{
		Sensitivity:          core.SensitivityPublic,
		SuggestedSensitivity: core.SensitivityRestricted,
		SuggestedCategory:    "SSN",
		SuggestedConfidence:  1.0,
		SuggestedAt:          time.Unix(1, 0),
		SuggestionSource:     "builtin",
	}
	src := catalog.SourceSchema{Source: "finance_db", Objects: []core.SchemaObject{{
		Name:       "invoices",
		Annotation: suggested,
		Columns:    []core.SchemaColumn{col("id", suggested)},
	}}}

	for _, a := range []parcel.Access{
		{Source: "finance_db", Table: "invoices", Columns: []string{"id"}},
		{Source: "finance_db", Table: "invoices"},
	} {
		if got := AccessSensitivity(src, a, core.SensitivityPublic); got != core.SensitivityPublic {
			t.Fatalf("suggested labels changed the outcome for %+v: got %v, want PUBLIC", a, got)
		}
	}
}

func TestAccessSensitivity_AmbiguousTableNameTakesTheMaxOverAllCandidates(t *testing.T) {
	src := catalog.SourceSchema{
		Source: "crm",
		Objects: []core.SchemaObject{
			{Name: "users", Columns: []core.SchemaColumn{col("id", annotated(core.SensitivityPublic))}},
			{Name: "users", Columns: []core.SchemaColumn{col("ssn", annotated(core.SensitivityRestricted))}},
		},
	}
	got := AccessSensitivity(src, parcel.Access{Source: "crm", Table: "users"}, core.SensitivityPublic)
	if got != core.SensitivityRestricted {
		t.Fatalf("ambiguous table name must classify as the strictest candidate, got %v want %v",
			got, core.SensitivityRestricted)
	}
}

func TestAccessSensitivity_ClassifiesFilterFieldsNotJustProjection(t *testing.T) {
	src := invoicesSource()
	for _, tt := range []struct {
		name   string
		access parcel.Access
		want   core.Sensitivity
	}{
		{
			name: "a restricted column reached only through the predicate",
			access: parcel.Access{
				Source: "finance_db", Table: "invoices", Columns: []string{"id"},
				Filter: eq("ssn", "x"),
			},
			want: core.SensitivityRestricted,
		},
		{
			name: "a confidential column reached only through the predicate",
			access: parcel.Access{
				Source: "finance_db", Table: "invoices", Columns: []string{"id"},
				Filter: eq("amount", "x"),
			},
			want: core.SensitivityConfidential,
		},
		{
			name: "a public predicate leaves the answer where the projection put it",
			access: parcel.Access{
				Source: "finance_db", Table: "invoices", Columns: []string{"id"},
				Filter: eq("id", "x"),
			},
			want: core.SensitivityPublic,
		},
		{
			name: "a predicate on a field introspection does not carry refuses",
			access: parcel.Access{
				Source: "finance_db", Table: "invoices", Columns: []string{"id"},
				Filter: eq("no_such_col", "x"),
			},
			want: core.SensitivityRestricted,
		},
		{
			name: "a nested predicate is walked, not just the root",
			access: parcel.Access{
				Source: "finance_db", Table: "invoices", Columns: []string{"id"},
				Filter: core.FilterDoc{Root: core.FilterNode{
					Op: core.FilterOpAnd,
					Children: []core.FilterNode{
						eq("id", "x").Root,
						eq("ssn", "y").Root,
					},
				}},
			},
			want: core.SensitivityRestricted,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := AccessSensitivity(src, tt.access, core.SensitivityPublic)
			if got != tt.want {
				t.Fatalf("AccessSensitivity = %v, want %v — the predicate selects the rows", got, tt.want)
			}
		})
	}
}

func TestAccessSensitivity_EmptyProjectionOverAColumnlessObjectRefuses(t *testing.T) {
	src := catalog.SourceSchema{
		Source:  "opaque",
		Objects: []core.SchemaObject{{Name: "blob", Kind: "table"}},
	}
	wide := parcel.Access{Source: "opaque", Table: "blob"}
	if got := AccessSensitivity(src, wide, core.SensitivityInternal); got != core.SensitivityRestricted {
		t.Fatalf("unrestricted projection over a columnless object = %v, want RESTRICTED", got)
	}
	narrow := parcel.Access{Source: "opaque", Table: "blob", Columns: []string{"anything"}}
	if got := AccessSensitivity(src, narrow, core.SensitivityInternal); got != core.SensitivityRestricted {
		t.Fatalf("named column over a columnless object = %v, want RESTRICTED", got)
	}
}
