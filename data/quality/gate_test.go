package quality

import (
	"testing"
)

type fakePin map[string]string

func (f fakePin) Region(s string) (string, bool) { r, ok := f[s]; return r, ok }

func TestCheckResidency(t *testing.T) {
	pin := fakePin{"pg": "us-east-1"}
	if err := checkResidency(pin, ReadRequest{SourceID: "pg", Region: "us-east-1"}); err != nil {
		t.Errorf("same region must be allowed: %v", err)
	}
	if checkResidency(pin, ReadRequest{SourceID: "pg", Region: "eu-west-1"}) == nil {
		t.Error("cross-region must be denied")
	}
	if checkResidency(pin, ReadRequest{SourceID: "unknown", Region: "us-east-1"}) == nil {
		t.Error("unknown pin must fail closed")
	}
	if checkResidency(pin, ReadRequest{SourceID: "pg"}) == nil {
		t.Error("empty caller region must fail closed")
	}
}
