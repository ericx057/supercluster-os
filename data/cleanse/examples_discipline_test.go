package cleanse

import (
	"reflect"
	"testing"
)

func TestExamplesContentDiscipline_OnlyExampleHoldsRawValues(t *testing.T) {
	rawFieldNames := map[string]bool{
		"Before":    true,
		"After":     true,
		"RawBefore": true,
		"RawAfter":  true,
		"RawValue":  true,
	}

	wireTypes := []interface{}{
		ColumnChange{},
		PreviewResult{},
	}

	for _, v := range wireTypes {
		typ := reflect.TypeOf(v)
		for i := range typ.NumField() {
			f := typ.Field(i)
			if !f.IsExported() {
				continue
			}
			if rawFieldNames[f.Name] {
				t.Errorf("type %s has raw-value field %q — raw cell values must be confined to Example; "+
					"if this field is intentional, review content-discipline with the security team first",
					typ.Name(), f.Name)
			}
		}
	}
}
