package cleanse

import (
	"regexp"
	"testing"
)

func TestValidateQuarantine(t *testing.T) {
	v := validateTransform{re: regexp.MustCompile(`^[^@]+@[^@]+\.[^@]+$`)}
	if _, act, _ := v.Apply(Row{"email": "a@b.com"}, "email"); act != ActionUnchanged {
		t.Error("valid email must pass unchanged")
	}
	out, act, _ := v.Apply(Row{"email": "nope"}, "email")
	if act != ActionQuarantine || out != "nope" {
		t.Errorf("invalid email = %q/%v, want quarantine/preserved", out, act)
	}
}
