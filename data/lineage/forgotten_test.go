package lineage

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"
)

type forgottenFixture struct {
	store *InMemStore
}

func newForgottenFixture(t *testing.T) *forgottenFixture {
	t.Helper()
	withFixedNow(t, fixedNow())
	return &forgottenFixture{store: NewInMemStore()}
}

func (f *forgottenFixture) putLink(t *testing.T, rec LinkRecord) LinkRecord {
	t.Helper()
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("store.Put: unexpected err = %v", err)
	}
	return rec
}

func candidateLinkIDs(cs []ForgottenCandidate) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.LinkRecord.LinkID
	}
	return out
}

func findCandidate(t *testing.T, cs []ForgottenCandidate, linkID string) ForgottenCandidate {
	t.Helper()
	for _, c := range cs {
		if c.LinkRecord.LinkID == linkID {
			return c
		}
	}
	t.Fatalf("candidate %q not found", linkID)
	return ForgottenCandidate{}
}

func TestForgottenWalker_SeedByResultID_SurfaceConsumers(t *testing.T) {
	f := newForgottenFixture(t)
	seed := makeResultID(t, 100)
	for i := 1; i <= 3; i++ {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(seed),
		))
	}

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{ResultID: seed}}, WalkOptions{})
	if err != nil {
		t.Fatalf("Candidates: unexpected err = %v", err)
	}
	if res.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
	if got, want := len(res.Candidates), 3; got != want {
		t.Fatalf("len(Candidates) = %d, want %d", got, want)
	}
	ids := candidateLinkIDs(res.Candidates)
	if !sort.StringsAreSorted(ids) {
		t.Fatalf("Candidates not sorted by LinkID: %v", ids)
	}
	if res.Tenant != "tenant-a" {
		t.Fatalf("Tenant = %q, want %q", res.Tenant, "tenant-a")
	}
	want := "result_id:" + seed.String()
	for _, c := range res.Candidates {
		if len(c.Reasons) != 1 || c.Reasons[0] != want {
			t.Fatalf("Reasons = %v, want [%q]", c.Reasons, want)
		}
	}
}

func TestForgottenWalker_SeedByRowHash_SurfaceProducerAndDescendants(t *testing.T) {
	f := newForgottenFixture(t)
	hashA := makeRowHash(1)
	producer := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 10)),
		withMutationResultID(makeResultID(t, 10)),
		withRowHashes(hashA),
	))
	child := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 11)),
		withMutationResultID(makeResultID(t, 11)),
		withDerivedFrom(producer.MutationResultID),
	))

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{RowHash: hashA}}, WalkOptions{})
	if err != nil {
		t.Fatalf("Candidates: unexpected err = %v", err)
	}
	if got, want := len(res.Candidates), 2; got != want {
		t.Fatalf("len(Candidates) = %d, want %d (producer + descendant)", got, want)
	}
	ids := candidateLinkIDs(res.Candidates)
	if !sort.StringsAreSorted(ids) {
		t.Fatalf("Candidates not sorted: %v", ids)
	}
	wantReason := "rowhash:" + hashA
	producerCand := findCandidate(t, res.Candidates, producer.LinkID)
	if len(producerCand.Reasons) != 1 || producerCand.Reasons[0] != wantReason {
		t.Fatalf("producer Reasons = %v, want [%q]", producerCand.Reasons, wantReason)
	}
	childCand := findCandidate(t, res.Candidates, child.LinkID)
	if len(childCand.Reasons) != 1 || childCand.Reasons[0] != wantReason {
		t.Fatalf("child Reasons = %v, want [%q]", childCand.Reasons, wantReason)
	}
}

func TestForgottenWalker_MultipleSeeds_Deduped(t *testing.T) {
	f := newForgottenFixture(t)
	seedA := makeResultID(t, 100)
	seedB := makeResultID(t, 101)
	x := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seedA, seedB),
	))

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{ResultID: seedA}, {ResultID: seedB}}, WalkOptions{})
	if err != nil {
		t.Fatalf("Candidates: unexpected err = %v", err)
	}
	if got := len(res.Candidates); got != 1 {
		t.Fatalf("len(Candidates) = %d, want 1 (deduped)", got)
	}
	c := res.Candidates[0]
	if c.LinkRecord.LinkID != x.LinkID {
		t.Fatalf("LinkID = %q, want %q", c.LinkRecord.LinkID, x.LinkID)
	}
	wantA := "result_id:" + seedA.String()
	wantB := "result_id:" + seedB.String()
	wantReasons := []string{wantA, wantB}
	sort.Strings(wantReasons)
	if len(c.Reasons) != 2 {
		t.Fatalf("len(Reasons) = %d, want 2", len(c.Reasons))
	}
	if c.Reasons[0] != wantReasons[0] || c.Reasons[1] != wantReasons[1] {
		t.Fatalf("Reasons = %v, want %v", c.Reasons, wantReasons)
	}
}

func TestForgottenWalker_MultipleSeeds_DistinctReasons(t *testing.T) {
	f := newForgottenFixture(t)
	seed1 := makeResultID(t, 100)
	seed2 := makeResultID(t, 101)
	seed3 := makeResultID(t, 102)
	r1 := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed1),
	))
	r2 := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(seed2),
	))
	r3 := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 3)),
		withMutationResultID(makeResultID(t, 3)),
		withDerivedFrom(seed3),
	))

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a", []ForgottenSeed{
		{ResultID: seed1}, {ResultID: seed2}, {ResultID: seed3},
	}, WalkOptions{})
	if err != nil {
		t.Fatalf("Candidates: unexpected err = %v", err)
	}
	if got := len(res.Candidates); got != 3 {
		t.Fatalf("len(Candidates) = %d, want 3", got)
	}
	for _, lid := range []string{r1.LinkID, r2.LinkID, r3.LinkID} {
		c := findCandidate(t, res.Candidates, lid)
		if len(c.Reasons) != 1 {
			t.Fatalf("LinkID %q Reasons = %v, want 1 entry", lid, c.Reasons)
		}
	}
	c1 := findCandidate(t, res.Candidates, r1.LinkID)
	if c1.Reasons[0] != "result_id:"+seed1.String() {
		t.Fatalf("r1 Reasons = %v, want [result_id:%s]", c1.Reasons, seed1)
	}
}

func TestForgottenWalker_RejectsEmptyTenant(t *testing.T) {
	f := newForgottenFixture(t)
	fw := NewForgottenWalker(f.store)
	seed := makeResultID(t, 1)
	_, err := fw.Candidates(context.Background(), "",
		[]ForgottenSeed{{ResultID: seed}}, WalkOptions{})
	if !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrInvalidTenant", err)
	}
}

func TestForgottenWalker_RejectsEmptySeeds(t *testing.T) {
	f := newForgottenFixture(t)
	fw := NewForgottenWalker(f.store)
	_, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{}, WalkOptions{})
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrInvalidResultID", err)
	}
}

func TestForgottenWalker_RejectsSeedWithBothEmpty(t *testing.T) {
	f := newForgottenFixture(t)
	fw := NewForgottenWalker(f.store)
	_, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{}}, WalkOptions{})
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrInvalidResultID", err)
	}
}

func TestForgottenWalker_RejectsSeedWithBothSet(t *testing.T) {
	f := newForgottenFixture(t)
	fw := NewForgottenWalker(f.store)
	_, err := fw.Candidates(context.Background(), "tenant-a", []ForgottenSeed{{
		ResultID: makeResultID(t, 1),
		RowHash:  makeRowHash(1),
	}}, WalkOptions{})
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrInvalidResultID", err)
	}
}

func TestForgottenWalker_RejectsBadResultID(t *testing.T) {
	f := newForgottenFixture(t)
	fw := NewForgottenWalker(f.store)
	_, err := fw.Candidates(context.Background(), "tenant-a", []ForgottenSeed{{
		ResultID: ResultID("not-a-uuid"),
	}}, WalkOptions{})
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrInvalidResultID", err)
	}
}

func TestForgottenWalker_RejectsBadRowHash(t *testing.T) {
	f := newForgottenFixture(t)
	fw := NewForgottenWalker(f.store)
	mixed := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	for _, bad := range []string{
		strings.ToUpper(mixed),
		mixed[:63],
		"zz" + mixed[2:],
	} {
		_, err := fw.Candidates(context.Background(), "tenant-a",
			[]ForgottenSeed{{RowHash: bad}}, WalkOptions{})
		if !errors.Is(err, ErrInvalidRowHash) {
			t.Fatalf("Candidates(rowhash=%q): err = %v, want errors.Is ErrInvalidRowHash", bad, err)
		}
	}
}

func TestForgottenWalker_TruncatedFlagSet(t *testing.T) {
	f := newForgottenFixture(t)
	seed := makeResultID(t, 100)
	parent := seed
	for i := 1; i <= 5; i++ {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(parent),
		))
		parent = makeResultID(t, i)
	}

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{ResultID: seed}}, WalkOptions{MaxDepth: 1})
	if !errors.Is(err, ErrDepthExceeded) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrDepthExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if len(res.Candidates) == 0 {
		t.Fatalf("len(Candidates) = 0, want partial set")
	}
}

func TestForgottenWalker_TenantIsolation(t *testing.T) {
	f := newForgottenFixture(t)
	seed := makeResultID(t, 100)
	f.putLink(t, newValidLinkRecord(t,
		withTenant("tenant-b"),
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	))

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{ResultID: seed}}, WalkOptions{})
	if err != nil {
		t.Fatalf("Candidates: unexpected err = %v", err)
	}
	if got := len(res.Candidates); got != 0 {
		t.Fatalf("len(Candidates) = %d, want 0 (tenant-isolated)", got)
	}
	if res.Tenant != "tenant-a" {
		t.Fatalf("Tenant = %q, want %q", res.Tenant, "tenant-a")
	}
}

func TestForgottenWalker_DeterministicOrder(t *testing.T) {
	seed := makeResultID(t, 100)

	build := func(t *testing.T, order []int) ForgottenResult {
		f := newForgottenFixture(t)
		for _, n := range order {
			f.putLink(t, newValidLinkRecord(t,
				withLinkID(makeLinkID(t, n)),
				withMutationResultID(makeResultID(t, n)),
				withDerivedFrom(seed),
			))
		}
		fw := NewForgottenWalker(f.store)
		res, err := fw.Candidates(context.Background(), "tenant-a",
			[]ForgottenSeed{{ResultID: seed}}, WalkOptions{})
		if err != nil {
			t.Fatalf("Candidates: unexpected err = %v", err)
		}
		return res
	}

	r1 := build(t, []int{1, 2, 3})
	r2 := build(t, []int{3, 1, 2})
	if len(r1.Candidates) != len(r2.Candidates) {
		t.Fatalf("lengths differ: %d vs %d", len(r1.Candidates), len(r2.Candidates))
	}
	ids1 := candidateLinkIDs(r1.Candidates)
	ids2 := candidateLinkIDs(r2.Candidates)
	for i := range ids1 {
		if ids1[i] != ids2[i] {
			t.Fatalf("Candidate[%d] LinkID differs: %q vs %q", i, ids1[i], ids2[i])
		}
	}
}

func TestForgottenWalker_ReasonsSorted(t *testing.T) {
	f := newForgottenFixture(t)
	seedLow := makeResultID(t, 1)
	seedHigh := makeResultID(t, 999)
	f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 5)),
		withMutationResultID(makeResultID(t, 5)),
		withDerivedFrom(seedLow, seedHigh),
	))

	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{ResultID: seedHigh}, {ResultID: seedLow}}, WalkOptions{})
	if err != nil {
		t.Fatalf("Candidates: unexpected err = %v", err)
	}
	if len(res.Candidates) != 1 {
		t.Fatalf("len(Candidates) = %d, want 1", len(res.Candidates))
	}
	reasons := res.Candidates[0].Reasons
	if !sort.StringsAreSorted(reasons) {
		t.Fatalf("Reasons not sorted: %v", reasons)
	}
	if len(reasons) != 2 {
		t.Fatalf("len(Reasons) = %d, want 2", len(reasons))
	}
}

func TestForgottenWalker_HonorsContextCancellation(t *testing.T) {
	f := newForgottenFixture(t)
	seed := makeResultID(t, 100)
	f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	))
	fw := NewForgottenWalker(f.store)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := fw.Candidates(ctx, "tenant-a",
		[]ForgottenSeed{{ResultID: seed}}, WalkOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Candidates: err = %v, want errors.Is context.Canceled", err)
	}
}

type rowHashErrStore struct {
	inner *InMemStore
	err   error
}

func (s *rowHashErrStore) Put(ctx context.Context, record LinkRecord) error {
	return s.inner.Put(ctx, record)
}
func (s *rowHashErrStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return s.inner.GetByLinkID(ctx, tenant, linkID)
}
func (s *rowHashErrStore) Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return s.inner.Forward(ctx, tenant, resultID)
}
func (s *rowHashErrStore) Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return s.inner.Backward(ctx, tenant, resultID)
}
func (s *rowHashErrStore) ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error) {
	return nil, s.err
}

func TestForgottenWalker_PropagatesStoreError(t *testing.T) {
	withFixedNow(t, fixedNow())
	sentinel := errors.New("synthetic ByRowHash failure")
	store := &rowHashErrStore{inner: NewInMemStore(), err: sentinel}
	fw := NewForgottenWalker(store)
	hash := makeRowHash(42)
	_, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{RowHash: hash}}, WalkOptions{})
	if !errors.Is(err, sentinel) {
		t.Fatalf("Candidates: err = %v, want errors.Is sentinel", err)
	}
}

type cancellingStore struct {
	inner   *InMemStore
	cancel  context.CancelFunc
	tripped bool
}

func (s *cancellingStore) Put(ctx context.Context, record LinkRecord) error {
	return s.inner.Put(ctx, record)
}
func (s *cancellingStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return s.inner.GetByLinkID(ctx, tenant, linkID)
}
func (s *cancellingStore) Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return s.inner.Forward(ctx, tenant, resultID)
}
func (s *cancellingStore) Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return s.inner.Backward(ctx, tenant, resultID)
}
func (s *cancellingStore) ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error) {
	out, err := s.inner.ByRowHash(ctx, tenant, rowHash)
	if !s.tripped {
		s.tripped = true
		s.cancel()
	}
	return out, err
}

func TestForgottenWalker_CtxCancelledBetweenSeeds(t *testing.T) {
	withFixedNow(t, fixedNow())
	hash := makeRowHash(7)
	inner := NewInMemStore()
	ctx, cancel := context.WithCancel(context.Background())
	store := &cancellingStore{inner: inner, cancel: cancel}
	fw := NewForgottenWalker(store)
	_, err := fw.Candidates(ctx, "tenant-a", []ForgottenSeed{
		{RowHash: hash},
		{RowHash: makeRowHash(8)},
	}, WalkOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Candidates: err = %v, want errors.Is context.Canceled", err)
	}
}

func TestForgottenWalker_RowHash_TruncatedFlagSet(t *testing.T) {
	f := newForgottenFixture(t)
	hash := makeRowHash(42)
	producer := f.putLink(t, newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withRowHashes(hash),
	))
	parent := producer.MutationResultID
	for i := 2; i <= 5; i++ {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(parent),
		))
		parent = makeResultID(t, i)
	}
	fw := NewForgottenWalker(f.store)
	res, err := fw.Candidates(context.Background(), "tenant-a",
		[]ForgottenSeed{{RowHash: hash}}, WalkOptions{MaxDepth: 1})
	if !errors.Is(err, ErrDepthExceeded) {
		t.Fatalf("Candidates: err = %v, want errors.Is ErrDepthExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if len(res.Candidates) < 1 {
		t.Fatalf("len(Candidates) = 0, want partial set with producer")
	}
}
