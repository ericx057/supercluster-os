package lineage

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

type Direction int

const (
	DirectionForward Direction = iota + 1
	DirectionBackward
)

func (d Direction) String() string {
	switch d {
	case DirectionForward:
		return "forward"
	case DirectionBackward:
		return "backward"
	default:
		return "unspecified"
	}
}

const (
	DefaultMaxDepth  = 1000
	DefaultMaxFanout = 10000
)

type WalkOptions struct {
	MaxDepth  int
	MaxFanout int
}

type WalkNode struct {
	LinkRecord LinkRecord
	Depth      int
}

type WalkResult struct {
	Direction Direction
	Seed      ResultID
	Nodes     []WalkNode
	Visited   int
	Truncated bool
}

type Walker struct {
	store Store
}

func NewWalker(store Store) *Walker {
	return &Walker{store: store}
}

func (w *Walker) Walk(ctx context.Context, tenant string, seed ResultID,
	direction Direction, opts WalkOptions) (WalkResult, error) {

	if err := ctx.Err(); err != nil {
		return WalkResult{Direction: direction, Seed: seed}, err
	}
	if err := validateWalkInput(tenant, seed, direction, opts); err != nil {
		return WalkResult{Direction: direction, Seed: seed}, err
	}
	opts = applyWalkDefaults(opts)

	result := WalkResult{Direction: direction, Seed: seed}

	// Each record is expanded once, at its shallowest depth, which makes cycles safe.
	visited := make(map[string]struct{})

	frontier, err := w.seedFrontier(ctx, tenant, seed, direction, opts.MaxFanout)
	if err != nil {
		if isWalkBoundsError(err) {
			result.Truncated = true
		}
		result.Visited = len(result.Nodes)
		return result, err
	}

	depth := 1
	for len(frontier) > 0 {
		if err := ctx.Err(); err != nil {
			result.Visited = len(result.Nodes)
			return result, err
		}
		if depth > opts.MaxDepth {
			result.Truncated = true
			result.Visited = len(result.Nodes)
			return result, fmt.Errorf("walker: depth %d exceeded cap %d: %w",
				depth, opts.MaxDepth, ErrDepthExceeded)
		}

		sort.Slice(frontier, func(i, j int) bool {
			return frontier[i].LinkID < frontier[j].LinkID
		})

		nextFrontier := make([]LinkRecord, 0)
		queued := make(map[string]struct{})
		for _, rec := range frontier {
			if _, seen := visited[rec.LinkID]; seen {
				continue
			}
			visited[rec.LinkID] = struct{}{}
			result.Nodes = append(result.Nodes, WalkNode{LinkRecord: rec, Depth: depth})

			neighbours, err := w.expand(ctx, tenant, rec, direction, opts.MaxFanout)
			if err != nil {
				if isWalkBoundsError(err) {
					result.Truncated = true
				}
				result.Visited = len(result.Nodes)
				return result, err
			}
			for _, n := range neighbours {
				if _, seen := visited[n.LinkID]; seen {
					continue
				}
				if _, dup := queued[n.LinkID]; dup {
					continue
				}
				queued[n.LinkID] = struct{}{}
				nextFrontier = append(nextFrontier, n)
			}
		}

		frontier = nextFrontier
		depth++
	}

	result.Visited = len(result.Nodes)
	return result, nil
}

func (w *Walker) seedFrontier(ctx context.Context, tenant string, seed ResultID,
	direction Direction, maxFanout int) ([]LinkRecord, error) {

	var (
		records []LinkRecord
		err     error
	)
	switch direction {
	case DirectionForward:
		records, err = w.store.Forward(ctx, tenant, seed)
	case DirectionBackward:
		records, err = w.store.Backward(ctx, tenant, seed)
	default:
		return nil, fmt.Errorf("walker: direction %d: %w", direction, ErrInvalidWalkOption)
	}
	if err != nil {
		return nil, fmt.Errorf("walker: %w", err)
	}
	if len(records) > maxFanout {
		return nil, fmt.Errorf("walker: seed fanout %d exceeded cap %d: %w",
			len(records), maxFanout, ErrFanoutExceeded)
	}
	return records, nil
}

func (w *Walker) expand(ctx context.Context, tenant string, rec LinkRecord,
	direction Direction, maxFanout int) ([]LinkRecord, error) {

	switch direction {
	case DirectionForward:
		neighbours, err := w.store.Forward(ctx, tenant, rec.MutationResultID)
		if err != nil {
			return nil, fmt.Errorf("walker: %w", err)
		}
		if len(neighbours) > maxFanout {
			return nil, fmt.Errorf("walker: link %q fanout %d exceeded cap %d: %w",
				rec.LinkID, len(neighbours), maxFanout, ErrFanoutExceeded)
		}
		return neighbours, nil
	case DirectionBackward:
		out := make([]LinkRecord, 0, len(rec.DerivedFrom))
		for _, parent := range rec.DerivedFrom {
			producers, err := w.store.Backward(ctx, tenant, parent)
			if err != nil {
				return nil, fmt.Errorf("walker: %w", err)
			}
			out = append(out, producers...)
			if len(out) > maxFanout {
				return nil, fmt.Errorf("walker: link %q backward fanout %d exceeded cap %d: %w",
					rec.LinkID, len(out), maxFanout, ErrFanoutExceeded)
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("walker: direction %d: %w", direction, ErrInvalidWalkOption)
	}
}

func validateWalkInput(tenant string, seed ResultID, direction Direction, opts WalkOptions) error {
	if tenant == "" {
		return fmt.Errorf("walker: tenant: empty: %w", ErrInvalidTenant)
	}
	if err := seed.Validate(); err != nil {
		return fmt.Errorf("walker: seed: %w", err)
	}
	if direction != DirectionForward && direction != DirectionBackward {
		return fmt.Errorf("walker: direction %d: %w", direction, ErrInvalidWalkOption)
	}
	if opts.MaxDepth < 0 {
		return fmt.Errorf("walker: max_depth %d < 0: %w", opts.MaxDepth, ErrInvalidWalkOption)
	}
	if opts.MaxFanout < 0 {
		return fmt.Errorf("walker: max_fanout %d < 0: %w", opts.MaxFanout, ErrInvalidWalkOption)
	}
	return nil
}

func applyWalkDefaults(opts WalkOptions) WalkOptions {
	if opts.MaxDepth == 0 {
		opts.MaxDepth = DefaultMaxDepth
	}
	if opts.MaxFanout == 0 {
		opts.MaxFanout = DefaultMaxFanout
	}
	return opts
}

func isWalkBoundsError(err error) bool {
	return errors.Is(err, ErrDepthExceeded) || errors.Is(err, ErrFanoutExceeded)
}
