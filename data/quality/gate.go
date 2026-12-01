package quality

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ReadRequest struct {
	TenantID string
	SourceID string
	Object   string
	Region   string
}

type ReadGate interface {
	AllowProfile(ctx context.Context, req ReadRequest) error
}

type ResidencyPin interface {
	Region(sourceID string) (string, bool)
}

func checkResidency(pin ResidencyPin, req ReadRequest) error {
	if req.Region == "" {
		return core.New(core.RESIDENCY_VIOLATION, "quality: caller region required")
	}
	region, ok := pin.Region(req.SourceID)
	if !ok {
		return core.New(core.RESIDENCY_VIOLATION, "quality: source region unknown")
	}
	if req.Region != region {
		return core.New(core.RESIDENCY_VIOLATION, "quality: cross-residency profile denied")
	}
	return nil
}
