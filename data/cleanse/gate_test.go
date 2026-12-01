package cleanse

import (
	"context"
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeRegions map[string]string

func (f fakeRegions) Region(source string) (string, bool) {
	r, ok := f[source]
	return r, ok
}

const testRegion = "us-east-1"

var testResidency = fakeRegions{"crm": testRegion}

func TestResidencyCheck(t *testing.T) {
	var ce *core.Error
	if err := (residencyCheck{}).verify("any"); !errors.As(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Errorf("unconfigured residency must fail closed, got %v", err)
	}
	if err := (residencyCheck{resolver: fakeRegions{"pg": "us-east-1"}}).verify("pg"); !errors.As(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Errorf("empty caller region must fail closed, got %v", err)
	}
	rc := residencyCheck{resolver: fakeRegions{"pg": "us-east-1"}, callerRegion: "us-east-1"}
	if err := rc.verify("pg"); err != nil {
		t.Errorf("same-region must pass: %v", err)
	}
	bad := residencyCheck{resolver: fakeRegions{"pg": "eu-west-1"}, callerRegion: "us-east-1"}
	if err := bad.verify("pg"); !errors.As(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Errorf("cross-region: want RESIDENCY_VIOLATION, got %v", err)
	}
	unknown := residencyCheck{resolver: fakeRegions{}, callerRegion: "us-east-1"}
	if err := unknown.verify("pg"); !errors.As(err, &ce) || ce.Code != core.RESIDENCY_VIOLATION {
		t.Errorf("unknown region: want RESIDENCY_VIOLATION, got %v", err)
	}
}

type denyGate struct{}

func (denyGate) Allow(_ context.Context, _, _, _, _ string) error {
	return core.New(core.INVALID_QUERY, "denied")
}
