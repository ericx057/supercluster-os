package lineage

import (
	"context"
	"fmt"
	"sort"
)

type ForgottenSeed struct {
	RowHash string

	ResultID ResultID
}

type ForgottenCandidate struct {
	LinkRecord LinkRecord

	Reasons []string
}

type ForgottenResult struct {
	Tenant string

	Candidates []ForgottenCandidate

	Truncated bool
}

type ForgottenWalker struct {
	walker *Walker
	store  Store
}

func NewForgottenWalker(store Store) *ForgottenWalker {
	return &ForgottenWalker{walker: NewWalker(store), store: store}
}

func (f *ForgottenWalker) Candidates(ctx context.Context, tenant string,
	seeds []ForgottenSeed, opts WalkOptions) (ForgottenResult, error) {

	if err := ctx.Err(); err != nil {
		return ForgottenResult{Tenant: tenant}, err
	}
	if err := validateForgottenInput(tenant, seeds); err != nil {
		return ForgottenResult{Tenant: tenant}, err
	}

	acc := newForgottenAccumulator(tenant)
	var boundsErr error
	for _, seed := range seeds {
		if err := ctx.Err(); err != nil {
			return acc.build(), err
		}
		if err := f.processSeed(ctx, tenant, seed, opts, acc); err != nil {
			if isWalkBoundsError(err) {
				acc.truncated = true
				if boundsErr == nil {
					boundsErr = err
				}
				continue
			}
			return acc.build(), err
		}
	}
	return acc.build(), boundsErr
}

func (f *ForgottenWalker) processSeed(ctx context.Context, tenant string,
	seed ForgottenSeed, opts WalkOptions, acc *forgottenAccumulator) error {

	reason := seedReason(seed)
	if seed.RowHash != "" {
		return f.processRowHashSeed(ctx, tenant, seed.RowHash, reason, opts, acc)
	}
	return f.processResultIDSeed(ctx, tenant, seed.ResultID, reason, opts, acc)
}

func (f *ForgottenWalker) processRowHashSeed(ctx context.Context, tenant,
	hash, reason string, opts WalkOptions, acc *forgottenAccumulator) error {

	records, err := f.store.ByRowHash(ctx, tenant, hash)
	if err != nil {
		return fmt.Errorf("forgotten: %w", err)
	}
	var boundsErr error
	for _, rec := range records {
		acc.add(rec, reason)
		res, walkErr := f.walker.Walk(ctx, tenant, rec.MutationResultID,
			DirectionForward, opts)
		for _, node := range res.Nodes {
			acc.add(node.LinkRecord, reason)
		}
		if res.Truncated {
			acc.truncated = true
		}
		if walkErr != nil {
			if isWalkBoundsError(walkErr) {
				acc.truncated = true
				if boundsErr == nil {
					boundsErr = fmt.Errorf("forgotten: %w", walkErr)
				}
				continue
			}
			return fmt.Errorf("forgotten: %w", walkErr)
		}
	}
	return boundsErr
}

func (f *ForgottenWalker) processResultIDSeed(ctx context.Context, tenant string,
	id ResultID, reason string, opts WalkOptions, acc *forgottenAccumulator) error {

	res, walkErr := f.walker.Walk(ctx, tenant, id, DirectionForward, opts)
	for _, node := range res.Nodes {
		acc.add(node.LinkRecord, reason)
	}
	if res.Truncated {
		acc.truncated = true
	}
	if walkErr != nil {
		return fmt.Errorf("forgotten: %w", walkErr)
	}
	return nil
}

func validateForgottenInput(tenant string, seeds []ForgottenSeed) error {
	if tenant == "" {
		return fmt.Errorf("forgotten: tenant: empty: %w", ErrInvalidTenant)
	}
	if len(seeds) == 0 {
		return fmt.Errorf("forgotten: seeds: empty: %w", ErrInvalidResultID)
	}
	for i, seed := range seeds {
		if err := validateForgottenSeed(seed); err != nil {
			return fmt.Errorf("forgotten: seeds[%d]: %w", i, err)
		}
	}
	return nil
}

func validateForgottenSeed(seed ForgottenSeed) error {
	hasHash := seed.RowHash != ""
	hasID := seed.ResultID != ""
	if !hasHash && !hasID {
		return fmt.Errorf("seed both row_hash and result_id empty: %w", ErrInvalidResultID)
	}
	if hasHash && hasID {
		return fmt.Errorf("seed has both row_hash and result_id set: %w", ErrInvalidResultID)
	}
	if hasHash {
		if err := validateRowHash(seed.RowHash); err != nil {
			return err
		}
	}
	if hasID {
		if err := seed.ResultID.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func seedReason(seed ForgottenSeed) string {
	if seed.RowHash != "" {
		return "rowhash:" + seed.RowHash
	}
	return "result_id:" + seed.ResultID.String()
}

type forgottenAccumulator struct {
	tenant     string
	candidates map[string]*candidateEntry
	truncated  bool
}

type candidateEntry struct {
	record  LinkRecord
	reasons map[string]struct{}
}

func newForgottenAccumulator(tenant string) *forgottenAccumulator {
	return &forgottenAccumulator{
		tenant:     tenant,
		candidates: make(map[string]*candidateEntry),
	}
}

func (a *forgottenAccumulator) add(rec LinkRecord, reason string) {
	entry, ok := a.candidates[rec.LinkID]
	if !ok {
		entry = &candidateEntry{
			record:  rec,
			reasons: make(map[string]struct{}),
		}
		a.candidates[rec.LinkID] = entry
	}
	entry.reasons[reason] = struct{}{}
}

func (a *forgottenAccumulator) build() ForgottenResult {
	out := ForgottenResult{
		Tenant:     a.tenant,
		Candidates: make([]ForgottenCandidate, 0, len(a.candidates)),
		Truncated:  a.truncated,
	}
	for _, entry := range a.candidates {
		reasons := make([]string, 0, len(entry.reasons))
		for r := range entry.reasons {
			reasons = append(reasons, r)
		}
		sort.Strings(reasons)
		out.Candidates = append(out.Candidates, ForgottenCandidate{
			LinkRecord: entry.record,
			Reasons:    reasons,
		})
	}
	sort.Slice(out.Candidates, func(i, j int) bool {
		return out.Candidates[i].LinkRecord.LinkID < out.Candidates[j].LinkRecord.LinkID
	})
	return out
}
