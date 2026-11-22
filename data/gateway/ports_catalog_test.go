package gateway

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestUnifiedSource_ObjectSchemasKeepObjectsAndSerialize(t *testing.T) {
	s := UnifiedSource{Source: "crm", Objects: []string{"contacts"}, ObjectSchemas: []CatalogObject{{
		Name: "contacts", Columns: []CatalogColumn{{Name: "id", Type: "int"}},
	}}}
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"objects":["contacts"]`, `"object_schemas"`, `"type":"int"`} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("missing %s in %s", want, b)
		}
	}
}
