package cleanse

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type PreviewGate interface {
	Allow(ctx context.Context, tenant, source, object, operator string) error
}

type ResidencyResolver interface {
	Region(source string) (region string, ok bool)
}

type residencyCheck struct {
	resolver     ResidencyResolver
	callerRegion string
}

func (rc residencyCheck) verify(source string) error {
	if rc.resolver == nil {
		return nil
	}
	region, ok := rc.resolver.Region(source)
	if !ok {
		return core.New(core.RESIDENCY_VIOLATION, "cleanse: source residency unknown")
	}
	if rc.callerRegion != "" && region != rc.callerRegion {
		return core.New(core.RESIDENCY_VIOLATION, "cleanse: cross-region preview denied")
	}
	return nil
}
