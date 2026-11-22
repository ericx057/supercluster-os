package lineage

import "fmt"

type RoleLineageRequirement struct {
	RequireLineage bool

	RoleID string
}

func CheckMutationLineage(req RoleLineageRequirement, derivedFrom []ResultID) error {
	if !req.RequireLineage {
		return nil
	}
	if len(derivedFrom) == 0 {
		return fmt.Errorf("policy: role=%q: %w", req.RoleID, ErrLineageRequired)
	}
	for i, id := range derivedFrom {
		if err := id.Validate(); err != nil {
			return fmt.Errorf("policy: role=%q: derived_from[%d]: %w", req.RoleID, i, err)
		}
	}
	return nil
}
