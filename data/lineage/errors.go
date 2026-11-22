package lineage

import "errors"

const MaxDerivedFromPerLink = 1024

const MaxRowHashesPerLink = 100_000

var (
	ErrInvalidResultID = errors.New("invalid result id")

	ErrInvalidTenant = errors.New("invalid tenant")

	ErrDepthExceeded = errors.New("lineage walk depth exceeded")

	ErrFanoutExceeded = errors.New("lineage walk fanout exceeded")

	ErrCrossTenant = errors.New("cross-tenant lineage access denied")

	ErrUnknownResultID = errors.New("unknown result id")

	ErrLineageRequired = errors.New("lineage required by policy")

	ErrTooManyDerivedFrom = errors.New("derived_from list exceeds cap")

	ErrInvalidRowHash = errors.New("invalid row hash")

	ErrInvalidLinkField = errors.New("invalid link field")

	ErrInvalidTimestamp = errors.New("invalid timestamp")

	ErrInvalidWalkOption = errors.New("invalid walk option")
)
