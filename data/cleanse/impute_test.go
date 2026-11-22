package cleanse

import "testing"

func TestImpute(t *testing.T) {
	d := imputeTransform{defaultValue: "unknown"}
	if out, act, _ := d.Apply(Row{"c": ""}, "c"); out != "unknown" || act != ActionChanged {
		t.Errorf("default impute = %q/%v", out, act)
	}
	if _, act, _ := d.Apply(Row{"c": "set"}, "c"); act != ActionUnchanged {
		t.Error("present value must be unchanged")
	}
	f := imputeTransform{defaultValue: "unknown", fromColumn: "raw"}
	if out, act, _ := f.Apply(Row{"c": "", "raw": "derived"}, "c"); out != "derived" || act != ActionChanged {
		t.Errorf("from_column impute = %q/%v", out, act)
	}
	if _, act, _ := (imputeTransform{fromColumn: "raw"}).Apply(Row{"c": "", "raw": ""}, "c"); act != ActionUnchanged {
		t.Error("no fill available must be unchanged")
	}
}
