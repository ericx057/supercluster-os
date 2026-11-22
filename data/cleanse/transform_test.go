package cleanse

import "testing"

type idTransform struct{}

func (idTransform) Apply(row Row, column string) (string, Action, error) {
	return row[column], ActionUnchanged, nil
}

var _ Transform = idTransform{}

func TestActionString(t *testing.T) {
	cases := map[Action]string{
		ActionUnchanged: "unchanged", ActionChanged: "changed",
		ActionQuarantine: "quarantine", Action(99): "unchanged",
	}
	for a, want := range cases {
		if got := a.String(); got != want {
			t.Errorf("Action(%d).String() = %q, want %q", int(a), got, want)
		}
	}
}

func TestChangedAction(t *testing.T) {
	if changedAction("a", "a") != ActionUnchanged {
		t.Error("equal in/out must be unchanged")
	}
	if changedAction("a", "b") != ActionChanged {
		t.Error("differing in/out must be changed")
	}
}
