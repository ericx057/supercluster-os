package cleanse

import "testing"

func TestNormalizeOps(t *testing.T) {
	row := Row{"name": "  Alice   Smith\t"}
	n := normalizeTransform{ops: []string{"trim", "collapse_whitespace", "lowercase"}}
	out, act, err := n.Apply(row, "name")
	if err != nil {
		t.Fatal(err)
	}
	if out != "alice smith" {
		t.Errorf("out = %q, want %q", out, "alice smith")
	}
	if act != ActionChanged {
		t.Errorf("act = %v, want changed", act)
	}
	if _, act, _ := (normalizeTransform{ops: []string{"trim"}}).Apply(Row{"c": "clean"}, "c"); act != ActionUnchanged {
		t.Error("clean value must be unchanged")
	}
	out2, _, _ := (normalizeTransform{ops: []string{"strip_control"}}).Apply(Row{"c": "a\x00b"}, "c")
	if out2 != "ab" {
		t.Errorf("strip_control out = %q, want %q", out2, "ab")
	}
}

func TestNormalizeUppercase(t *testing.T) {
	out, act, _ := (normalizeTransform{ops: []string{"uppercase"}}).Apply(Row{"c": "hello"}, "c")
	if out != "HELLO" || act != ActionChanged {
		t.Errorf("uppercase: out=%q act=%v, want HELLO/changed", out, act)
	}
}

func TestNormalizeToValidUTF8(t *testing.T) {
	invalid := string([]byte{0xff, 0xfe, 0x68, 0x69})
	out, act, _ := (normalizeTransform{ops: []string{"to_valid_utf8"}}).Apply(Row{"c": invalid}, "c")
	if act != ActionChanged {
		t.Errorf("to_valid_utf8: want changed for invalid UTF-8, got %v", act)
	}
	_ = out
}
