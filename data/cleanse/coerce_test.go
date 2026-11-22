package cleanse

import (
	"strings"
	"testing"
)

func TestStrftimeToGoLayout(t *testing.T) {
	if got := strftimeToGoLayout("MM/DD/YYYY"); got != "01/02/2006" {
		t.Errorf("layout = %q, want %q", got, "01/02/2006")
	}
}

func TestCoerce(t *testing.T) {
	c := coerceTransform{to: "date", fromLayout: strftimeToGoLayout("MM/DD/YYYY")}
	out, act, err := c.Apply(Row{"d": "03/14/2021"}, "d")
	if err != nil {
		t.Fatal(err)
	}
	if out != "2021-03-14" || act != ActionChanged {
		t.Errorf("date coerce = %q/%v, want 2021-03-14/changed", out, act)
	}
	out, act, _ = c.Apply(Row{"d": "not a date"}, "d")
	if act != ActionQuarantine || out != "not a date" {
		t.Errorf("bad date = %q/%v, want quarantine/preserved", out, act)
	}
	out, act, _ = (coerceTransform{to: "int"}).Apply(Row{"n": " 42 "}, "n")
	if out != "42" || act != ActionChanged {
		t.Errorf("int coerce = %q/%v", out, act)
	}
	if _, act, _ := (coerceTransform{to: "int"}).Apply(Row{"n": ""}, "n"); act != ActionUnchanged {
		t.Error("empty input must be unchanged")
	}
}

func TestCoerceFloatAndNumber(t *testing.T) {
	for _, to := range []string{"float", "number"} {
		out, act, err := (coerceTransform{to: to}).Apply(Row{"v": " 3.14 "}, "v")
		if err != nil || act != ActionChanged {
			t.Errorf("%s: parseable float: act=%v err=%v", to, act, err)
		}
		if !strings.HasPrefix(out, "3.14") {
			t.Errorf("%s: output %q does not start with 3.14", to, out)
		}
		canonical := out
		_, act2, _ := (coerceTransform{to: to}).Apply(Row{"v": canonical}, "v")
		if act2 != ActionUnchanged {
			t.Errorf("%s: canonical input should be unchanged, got %v", to, act2)
		}
		_, act3, _ := (coerceTransform{to: to}).Apply(Row{"v": "not-a-float"}, "v")
		if act3 != ActionQuarantine {
			t.Errorf("%s: unparseable: want quarantine, got %v", to, act3)
		}
	}
}

func TestCoerceBool(t *testing.T) {
	c := coerceTransform{to: "bool"}
	_, act, err := c.Apply(Row{"b": "true"}, "b")
	if err != nil {
		t.Fatal(err)
	}
	if act != ActionUnchanged {
		t.Errorf("bool 'true': want unchanged, got %v", act)
	}
	out, act, _ := c.Apply(Row{"b": "1"}, "b")
	if out != "true" || act != ActionChanged {
		t.Errorf("bool '1': want true/changed, got %q/%v", out, act)
	}
	if _, act, _ := c.Apply(Row{"b": "maybe"}, "b"); act != ActionQuarantine {
		t.Errorf("bool 'maybe': want quarantine, got %v", act)
	}
}

func TestCoerceDatetime(t *testing.T) {
	c := coerceTransform{to: "datetime", fromLayout: "2006-01-02"}
	out, act, err := c.Apply(Row{"ts": "2021-03-14"}, "ts")
	if err != nil {
		t.Fatal(err)
	}
	if act != ActionChanged {
		t.Errorf("datetime coerce: want changed, got %v", act)
	}
	if !strings.Contains(out, "T") {
		t.Errorf("datetime output %q does not look like RFC3339", out)
	}
	if _, act, _ := c.Apply(Row{"ts": "not-a-date"}, "ts"); act != ActionQuarantine {
		t.Errorf("datetime unparseable: want quarantine, got %v", act)
	}
}

func TestCoerceUnknownType(t *testing.T) {
	_, act, _ := (coerceTransform{to: "jsonb"}).Apply(Row{"v": "foo"}, "v")
	if act != ActionUnchanged {
		t.Errorf("unknown coerce type: want unchanged, got %v", act)
	}
}
