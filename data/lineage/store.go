package lineage

import (
	"context"
	"fmt"
	"sync"
)

type Store interface {
	Put(ctx context.Context, record LinkRecord) error

	GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error)

	Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error)

	Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error)

	ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error)
}

type InMemStore struct {
	mu sync.RWMutex

	records map[string]map[string]LinkRecord

	forwardIdx map[string]map[ResultID][]string

	backwardIdx map[string]map[ResultID][]string

	rowHashIdx map[string]map[string][]string
}

func NewInMemStore() *InMemStore {
	return &InMemStore{
		records:     make(map[string]map[string]LinkRecord),
		forwardIdx:  make(map[string]map[ResultID][]string),
		backwardIdx: make(map[string]map[ResultID][]string),
		rowHashIdx:  make(map[string]map[string][]string),
	}
}

func (s *InMemStore) Put(ctx context.Context, record LinkRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePutInput(record); err != nil {
		return err
	}
	stored := deepCopyLink(record)

	s.mu.Lock()
	defer s.mu.Unlock()

	if old, ok := s.records[stored.Tenant][stored.LinkID]; ok {
		s.removeIndices(old)
	}
	s.insertRecord(stored)
	s.insertIndices(stored)
	return nil
}

func (s *InMemStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	if err := ctx.Err(); err != nil {
		return LinkRecord{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec, ok := s.records[tenant][linkID]
	if !ok {
		return LinkRecord{}, fmt.Errorf("store: link_id %q: %w", linkID, ErrUnknownResultID)
	}
	return deepCopyLink(rec), nil
}

func (s *InMemStore) Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.collectByLinkIDs(tenant, s.forwardIdx[tenant][resultID]), nil
}

func (s *InMemStore) Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.collectByLinkIDs(tenant, s.backwardIdx[tenant][resultID]), nil
}

func (s *InMemStore) ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.collectByLinkIDs(tenant, s.rowHashIdx[tenant][rowHash]), nil
}

func validatePutInput(record LinkRecord) error {
	if record.Tenant == "" {
		return fmt.Errorf("store: tenant: empty: %w", ErrInvalidTenant)
	}
	if record.LinkID == "" {
		return fmt.Errorf("store: link_id: empty: %w", ErrInvalidResultID)
	}
	if record.MutationResultID == "" {
		return fmt.Errorf("store: mutation_result_id: empty: %w", ErrInvalidResultID)
	}
	return nil
}

func deepCopyLink(r LinkRecord) LinkRecord {
	out := r
	if len(r.DerivedFrom) > 0 {
		out.DerivedFrom = make([]ResultID, len(r.DerivedFrom))
		copy(out.DerivedFrom, r.DerivedFrom)
	} else {
		out.DerivedFrom = nil
	}
	if len(r.RowHashes) > 0 {
		out.RowHashes = make([]string, len(r.RowHashes))
		copy(out.RowHashes, r.RowHashes)
	} else {
		out.RowHashes = nil
	}
	return out
}

func (s *InMemStore) insertRecord(r LinkRecord) {
	byLinkID, ok := s.records[r.Tenant]
	if !ok {
		byLinkID = make(map[string]LinkRecord)
		s.records[r.Tenant] = byLinkID
	}
	byLinkID[r.LinkID] = r
}

func (s *InMemStore) insertIndices(r LinkRecord) {
	s.addToForwardIdx(r.Tenant, r.LinkID, r.DerivedFrom)
	s.setBackwardIdx(r.Tenant, r.LinkID, r.MutationResultID)
	s.addToRowHashIdx(r.Tenant, r.LinkID, r.RowHashes)
}

func (s *InMemStore) removeIndices(r LinkRecord) {
	s.removeFromForwardIdx(r.Tenant, r.LinkID, r.DerivedFrom)
	s.clearBackwardIdx(r.Tenant, r.LinkID, r.MutationResultID)
	s.removeFromRowHashIdx(r.Tenant, r.LinkID, r.RowHashes)
}

func (s *InMemStore) addToForwardIdx(tenant, linkID string, derivedFrom []ResultID) {
	byParent, ok := s.forwardIdx[tenant]
	if !ok {
		byParent = make(map[ResultID][]string)
		s.forwardIdx[tenant] = byParent
	}
	for _, parent := range derivedFrom {
		byParent[parent] = append(byParent[parent], linkID)
	}
}

func (s *InMemStore) removeFromForwardIdx(tenant, linkID string, derivedFrom []ResultID) {
	byParent, ok := s.forwardIdx[tenant]
	if !ok {
		return
	}
	for _, parent := range derivedFrom {
		byParent[parent] = removeString(byParent[parent], linkID)
		if len(byParent[parent]) == 0 {
			delete(byParent, parent)
		}
	}
}

func (s *InMemStore) setBackwardIdx(tenant, linkID string, mutation ResultID) {
	byMutation, ok := s.backwardIdx[tenant]
	if !ok {
		byMutation = make(map[ResultID][]string)
		s.backwardIdx[tenant] = byMutation
	}
	byMutation[mutation] = appendUniqueString(byMutation[mutation], linkID)
}

func (s *InMemStore) clearBackwardIdx(tenant, linkID string, mutation ResultID) {
	byMutation, ok := s.backwardIdx[tenant]
	if !ok {
		return
	}
	byMutation[mutation] = removeString(byMutation[mutation], linkID)
	if len(byMutation[mutation]) == 0 {
		delete(byMutation, mutation)
	}
}

func (s *InMemStore) addToRowHashIdx(tenant, linkID string, rowHashes []string) {
	if len(rowHashes) == 0 {
		return
	}
	byHash, ok := s.rowHashIdx[tenant]
	if !ok {
		byHash = make(map[string][]string)
		s.rowHashIdx[tenant] = byHash
	}
	for _, h := range rowHashes {
		byHash[h] = appendUniqueString(byHash[h], linkID)
	}
}

func appendUniqueString(slice []string, item string) []string {
	for _, s := range slice {
		if s == item {
			return slice
		}
	}
	return append(slice, item)
}

func (s *InMemStore) removeFromRowHashIdx(tenant, linkID string, rowHashes []string) {
	byHash, ok := s.rowHashIdx[tenant]
	if !ok {
		return
	}
	for _, h := range rowHashes {
		byHash[h] = removeString(byHash[h], linkID)
		if len(byHash[h]) == 0 {
			delete(byHash, h)
		}
	}
}

func (s *InMemStore) collectByLinkIDs(tenant string, linkIDs []string) []LinkRecord {
	out := make([]LinkRecord, 0, len(linkIDs))
	byLinkID, ok := s.records[tenant]
	if !ok {
		return out
	}
	for _, lid := range linkIDs {
		if rec, ok := byLinkID[lid]; ok {
			out = append(out, deepCopyLink(rec))
		}
	}
	return out
}

func removeString(ids []string, v string) []string {
	for i, s := range ids {
		if s == v {
			return append(ids[:i], ids[i+1:]...)
		}
	}
	return ids
}
