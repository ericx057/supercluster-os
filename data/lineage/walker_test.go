package lineage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"testing"
)

type walkerFixture struct {
	store *InMemStore
}

func newWalkerFixture(t *testing.T) *walkerFixture {
	t.Helper()
	withFixedNow(t, fixedNow())
	return &walkerFixture{store: NewInMemStore()}
}

func (f *walkerFixture) putLink(t *testing.T, rec LinkRecord) LinkRecord {
	t.Helper()
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("store.Put: unexpected err = %v", err)
	}
	return rec
}

func makeResultID(t *testing.T, n int) ResultID {
	t.Helper()
	s := fmt.Sprintf("00000000-0000-4000-9000-%012x", n)
	id, err := ParseResultID(s)
	if err != nil {
		t.Fatalf("ParseResultID(%q): %v", s, err)
	}
	return id
}

func collectLinkIDs(nodes []WalkNode) []string {
	out := make([]string, len(nodes))
	for i, n := range nodes {
		out[i] = n.LinkRecord.LinkID
	}
	return out
}

func TestWalker_Forward_OneHop(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)
	rec := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	f.putLink(t, rec)

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), rec.Tenant, seed, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk forward: unexpected err = %v", err)
	}
	if res.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
	if got, want := len(res.Nodes), 1; got != want {
		t.Fatalf("len(Nodes) = %d, want %d", got, want)
	}
	if got := res.Nodes[0].Depth; got != 1 {
		t.Fatalf("Nodes[0].Depth = %d, want 1", got)
	}
	if res.Nodes[0].LinkRecord.LinkID != rec.LinkID {
		t.Fatalf("Nodes[0].LinkID = %q, want %q", res.Nodes[0].LinkRecord.LinkID, rec.LinkID)
	}
	if res.Visited != 1 {
		t.Fatalf("Visited = %d, want 1", res.Visited)
	}
	if res.Direction != DirectionForward {
		t.Fatalf("Direction = %v, want forward", res.Direction)
	}
	if res.Seed != seed {
		t.Fatalf("Seed = %v, want %v", res.Seed, seed)
	}
}

func TestWalker_Backward_OneHop(t *testing.T) {
	f := newWalkerFixture(t)
	parent := makeResultID(t, 100)
	mutation := makeResultID(t, 1)
	rec := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(mutation),
		withDerivedFrom(parent),
	)
	f.putLink(t, rec)

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), rec.Tenant, mutation, DirectionBackward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk backward: unexpected err = %v", err)
	}
	if got, want := len(res.Nodes), 1; got != want {
		t.Fatalf("len(Nodes) = %d, want %d", got, want)
	}
	if got := res.Nodes[0].Depth; got != 1 {
		t.Fatalf("Nodes[0].Depth = %d, want 1", got)
	}
	if res.Nodes[0].LinkRecord.LinkID != rec.LinkID {
		t.Fatalf("Nodes[0].LinkID = %q, want %q", res.Nodes[0].LinkRecord.LinkID, rec.LinkID)
	}
	if res.Direction != DirectionBackward {
		t.Fatalf("Direction = %v, want backward", res.Direction)
	}
}

func TestWalker_Forward_TwoHops(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)

	link1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	link2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(link1.MutationResultID),
	)
	f.putLink(t, link1)
	f.putLink(t, link2)

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), link1.Tenant, seed, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk: %v", err)
	}
	if got, want := len(res.Nodes), 2; got != want {
		t.Fatalf("len(Nodes) = %d, want %d", got, want)
	}
	if d1, d2 := res.Nodes[0].Depth, res.Nodes[1].Depth; d1 != 1 || d2 != 2 {
		t.Fatalf("depths = (%d, %d), want (1, 2)", d1, d2)
	}
	if res.Nodes[0].LinkRecord.LinkID != link1.LinkID {
		t.Fatalf("Nodes[0] = %q, want %q", res.Nodes[0].LinkRecord.LinkID, link1.LinkID)
	}
	if res.Nodes[1].LinkRecord.LinkID != link2.LinkID {
		t.Fatalf("Nodes[1] = %q, want %q", res.Nodes[1].LinkRecord.LinkID, link2.LinkID)
	}
}

func TestWalker_Backward_TwoHops(t *testing.T) {
	f := newWalkerFixture(t)
	parent := makeResultID(t, 100)
	link1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(parent),
	)
	link2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(link1.MutationResultID),
	)
	f.putLink(t, link1)
	f.putLink(t, link2)

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), link1.Tenant, link2.MutationResultID, DirectionBackward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk: %v", err)
	}
	if got, want := len(res.Nodes), 2; got != want {
		t.Fatalf("len(Nodes) = %d, want %d", got, want)
	}
	if d1, d2 := res.Nodes[0].Depth, res.Nodes[1].Depth; d1 != 1 || d2 != 2 {
		t.Fatalf("depths = (%d, %d), want (1, 2)", d1, d2)
	}
	if res.Nodes[0].LinkRecord.LinkID != link2.LinkID {
		t.Fatalf("Nodes[0] = %q, want %q", res.Nodes[0].LinkRecord.LinkID, link2.LinkID)
	}
	if res.Nodes[1].LinkRecord.LinkID != link1.LinkID {
		t.Fatalf("Nodes[1] = %q, want %q", res.Nodes[1].LinkRecord.LinkID, link1.LinkID)
	}
}

func TestWalker_DepthCapTruncatesWithError(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)
	parent := seed
	var links []LinkRecord
	for i := 1; i <= 5; i++ {
		link := newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(parent),
		)
		f.putLink(t, link)
		links = append(links, link)
		parent = link.MutationResultID
	}

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), links[0].Tenant, seed, DirectionForward, WalkOptions{MaxDepth: 2})
	if !errors.Is(err, ErrDepthExceeded) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrDepthExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if got, want := len(res.Nodes), 2; got != want {
		t.Fatalf("len(Nodes) = %d, want %d (partial)", got, want)
	}
	if d1, d2 := res.Nodes[0].Depth, res.Nodes[1].Depth; d1 != 1 || d2 != 2 {
		t.Fatalf("depths = (%d, %d), want (1, 2)", d1, d2)
	}
	if res.Visited != len(res.Nodes) {
		t.Fatalf("Visited = %d, len(Nodes) = %d", res.Visited, len(res.Nodes))
	}
}

func TestWalker_FanoutCapTruncatesWithError(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)
	for i := 1; i <= 20; i++ {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(seed),
		))
	}

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{MaxFanout: 10})
	if !errors.Is(err, ErrFanoutExceeded) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrFanoutExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
}

func TestWalker_Cycle_Forward(t *testing.T) {
	f := newWalkerFixture(t)
	idA := makeResultID(t, 1)
	idB := makeResultID(t, 2)
	linkA := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 10)),
		withMutationResultID(idA),
		withDerivedFrom(idB),
	)
	linkB := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 11)),
		withMutationResultID(idB),
		withDerivedFrom(idA),
	)
	f.putLink(t, linkA)
	f.putLink(t, linkB)

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), linkA.Tenant, idA, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk forward (cycle): unexpected err = %v", err)
	}
	if got := len(res.Nodes); got > 2 {
		t.Fatalf("len(Nodes) = %d, want <= 2 (cycle-safe)", got)
	}
	seen := make(map[string]int)
	for _, n := range res.Nodes {
		seen[n.LinkRecord.LinkID]++
	}
	for lid, count := range seen {
		if count != 1 {
			t.Fatalf("LinkID %q visited %d times, want 1", lid, count)
		}
	}
}

func TestWalker_EmptyResult(t *testing.T) {
	f := newWalkerFixture(t)
	w := NewWalker(f.store)
	seed := makeResultID(t, 999)
	res, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk on empty store: unexpected err = %v", err)
	}
	if len(res.Nodes) != 0 {
		t.Fatalf("len(Nodes) = %d, want 0", len(res.Nodes))
	}
	if res.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
	if res.Visited != 0 {
		t.Fatalf("Visited = %d, want 0", res.Visited)
	}
}

func TestWalker_RejectsEmptyTenant(t *testing.T) {
	f := newWalkerFixture(t)
	w := NewWalker(f.store)
	seed := makeResultID(t, 1)
	_, err := w.Walk(context.Background(), "", seed, DirectionForward, WalkOptions{})
	if !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrInvalidTenant", err)
	}
}

func TestWalker_RejectsInvalidSeed(t *testing.T) {
	f := newWalkerFixture(t)
	w := NewWalker(f.store)
	_, err := w.Walk(context.Background(), "tenant-a", ResultID("not-a-uuid"), DirectionForward, WalkOptions{})
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrInvalidResultID", err)
	}
}

func TestWalker_RejectsInvalidDirection(t *testing.T) {
	f := newWalkerFixture(t)
	w := NewWalker(f.store)
	seed := makeResultID(t, 1)
	_, err := w.Walk(context.Background(), "tenant-a", seed, Direction(99), WalkOptions{})
	if !errors.Is(err, ErrInvalidWalkOption) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrInvalidWalkOption", err)
	}
}

func TestWalker_RejectsNegativeMaxDepth(t *testing.T) {
	f := newWalkerFixture(t)
	w := NewWalker(f.store)
	seed := makeResultID(t, 1)
	_, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{MaxDepth: -1})
	if !errors.Is(err, ErrInvalidWalkOption) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrInvalidWalkOption", err)
	}
}

func TestWalker_RejectsNegativeMaxFanout(t *testing.T) {
	f := newWalkerFixture(t)
	w := NewWalker(f.store)
	seed := makeResultID(t, 1)
	_, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{MaxFanout: -1})
	if !errors.Is(err, ErrInvalidWalkOption) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrInvalidWalkOption", err)
	}
}

func TestWalker_DefaultsAppliedWhenZero(t *testing.T) {
	f := newWalkerFixture(t)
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

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk with zero opts: unexpected err = %v", err)
	}
	if got, want := len(res.Nodes), 5; got != want {
		t.Fatalf("len(Nodes) = %d, want %d", got, want)
	}
	if res.Truncated {
		t.Fatalf("Truncated = true, want false")
	}
}

func TestWalker_Forward_Deterministic(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)
	hiID := makeLinkID(t, 20)
	loID := makeLinkID(t, 10)
	if !(loID < hiID) {
		t.Fatalf("test invariant: loID %q should sort before hiID %q", loID, hiID)
	}
	f.putLink(t, newValidLinkRecord(t,
		withLinkID(hiID),
		withMutationResultID(makeResultID(t, 20)),
		withDerivedFrom(seed),
	))
	f.putLink(t, newValidLinkRecord(t,
		withLinkID(loID),
		withMutationResultID(makeResultID(t, 10)),
		withDerivedFrom(seed),
	))

	w := NewWalker(f.store)
	run1, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk run1: %v", err)
	}
	run2, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{})
	if err != nil {
		t.Fatalf("Walk run2: %v", err)
	}
	if got := collectLinkIDs(run1.Nodes); !sort.StringsAreSorted(got) {
		t.Fatalf("run1 LinkIDs not sorted ascending: %v", got)
	}
	ids1 := collectLinkIDs(run1.Nodes)
	ids2 := collectLinkIDs(run2.Nodes)
	if len(ids1) != len(ids2) {
		t.Fatalf("run sizes differ: %d vs %d", len(ids1), len(ids2))
	}
	for i := range ids1 {
		if ids1[i] != ids2[i] {
			t.Fatalf("run1[%d] = %q, run2[%d] = %q (non-deterministic)", i, ids1[i], i, ids2[i])
		}
	}
}

func TestWalker_HonorsContextCancellation(t *testing.T) {
	f := newWalkerFixture(t)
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

	w := NewWalker(f.store)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := w.Walk(ctx, "tenant-a", seed, DirectionForward, WalkOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Walk: err = %v, want errors.Is context.Canceled", err)
	}
}

var errStoreSentinel = errors.New("synthetic store failure")

type errStore struct{}

func (errStore) Put(ctx context.Context, record LinkRecord) error { return nil }
func (errStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return LinkRecord{}, errStoreSentinel
}
func (errStore) Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return nil, errStoreSentinel
}
func (errStore) Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return nil, errStoreSentinel
}
func (errStore) ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error) {
	return nil, errStoreSentinel
}

func TestWalker_PropagatesStoreError(t *testing.T) {
	withFixedNow(t, fixedNow())
	w := NewWalker(errStore{})
	seed := makeResultID(t, 1)
	_, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{})
	if !errors.Is(err, errStoreSentinel) {
		t.Fatalf("Walk: err = %v, want errors.Is errStoreSentinel", err)
	}
}

func TestWalker_PropagatesStoreError_Backward(t *testing.T) {
	withFixedNow(t, fixedNow())
	w := NewWalker(errStore{})
	seed := makeResultID(t, 1)
	_, err := w.Walk(context.Background(), "tenant-a", seed, DirectionBackward, WalkOptions{})
	if !errors.Is(err, errStoreSentinel) {
		t.Fatalf("Walk: err = %v, want errors.Is errStoreSentinel", err)
	}
}

func TestWalker_FanoutCap_MidWalk(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)
	m1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	f.putLink(t, m1)
	for i := 2; i <= 6; i++ {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(m1.MutationResultID),
		))
	}
	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), m1.Tenant, seed, DirectionForward, WalkOptions{MaxFanout: 3})
	if !errors.Is(err, ErrFanoutExceeded) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrFanoutExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if res.Visited != len(res.Nodes) {
		t.Fatalf("Visited = %d, len(Nodes) = %d", res.Visited, len(res.Nodes))
	}
}

func TestWalker_Backward_FanoutCap_MidWalk(t *testing.T) {
	f := newWalkerFixture(t)
	parents := []ResultID{
		makeResultID(t, 100),
		makeResultID(t, 101),
		makeResultID(t, 102),
		makeResultID(t, 103),
	}
	for i, p := range parents {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, 50+i)),
			withMutationResultID(p),
			withDerivedFrom(makeResultID(t, 1000+i)),
		))
	}
	mutation := makeResultID(t, 1)
	central := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(mutation),
		withDerivedFrom(parents...),
	)
	f.putLink(t, central)

	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), central.Tenant, mutation, DirectionBackward, WalkOptions{MaxFanout: 2})
	if !errors.Is(err, ErrFanoutExceeded) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrFanoutExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
}

func TestWalker_FanoutCap_AtSeed(t *testing.T) {
	f := newWalkerFixture(t)
	seed := makeResultID(t, 100)
	for i := 1; i <= 5; i++ {
		f.putLink(t, newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withMutationResultID(makeResultID(t, i)),
			withDerivedFrom(seed),
		))
	}
	w := NewWalker(f.store)
	res, err := w.Walk(context.Background(), "tenant-a", seed, DirectionForward, WalkOptions{MaxFanout: 3})
	if !errors.Is(err, ErrFanoutExceeded) {
		t.Fatalf("Walk: err = %v, want errors.Is ErrFanoutExceeded", err)
	}
	if !res.Truncated {
		t.Fatalf("Truncated = false, want true")
	}
	if got := len(res.Nodes); got != 0 {
		t.Fatalf("len(Nodes) = %d, want 0 (truncated at seed)", got)
	}
}

type flakyStore struct {
	inner      *InMemStore
	calls      int
	failOnCall int
	failErr    error
}

func (s *flakyStore) Put(ctx context.Context, record LinkRecord) error {
	return s.inner.Put(ctx, record)
}
func (s *flakyStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return s.inner.GetByLinkID(ctx, tenant, linkID)
}
func (s *flakyStore) Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	s.calls++
	if s.calls == s.failOnCall {
		return nil, s.failErr
	}
	return s.inner.Forward(ctx, tenant, resultID)
}
func (s *flakyStore) Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	s.calls++
	if s.calls == s.failOnCall {
		return nil, s.failErr
	}
	return s.inner.Backward(ctx, tenant, resultID)
}
func (s *flakyStore) ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error) {
	return s.inner.ByRowHash(ctx, tenant, rowHash)
}

func TestWalker_PropagatesStoreError_ExpandForward(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := NewInMemStore()
	seed := makeResultID(t, 100)
	m1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	m2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(m1.MutationResultID),
	)
	if err := in.Put(context.Background(), m1); err != nil {
		t.Fatalf("Put m1: %v", err)
	}
	if err := in.Put(context.Background(), m2); err != nil {
		t.Fatalf("Put m2: %v", err)
	}
	flaky := &flakyStore{
		inner:      in,
		failOnCall: 2,
		failErr:    errStoreSentinel,
	}
	w := NewWalker(flaky)
	_, err := w.Walk(context.Background(), m1.Tenant, seed, DirectionForward, WalkOptions{})
	if !errors.Is(err, errStoreSentinel) {
		t.Fatalf("Walk: err = %v, want errors.Is errStoreSentinel", err)
	}
}

func TestWalker_PropagatesStoreError_ExpandBackward(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := NewInMemStore()
	parents := []ResultID{
		makeResultID(t, 100),
		makeResultID(t, 101),
	}
	for i, p := range parents {
		producer := newValidLinkRecord(t,
			withLinkID(makeLinkID(t, 50+i)),
			withMutationResultID(p),
			withDerivedFrom(makeResultID(t, 1000+i)),
		)
		if err := in.Put(context.Background(), producer); err != nil {
			t.Fatalf("Put producer: %v", err)
		}
	}
	mutation := makeResultID(t, 1)
	central := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(mutation),
		withDerivedFrom(parents...),
	)
	if err := in.Put(context.Background(), central); err != nil {
		t.Fatalf("Put central: %v", err)
	}
	flaky := &flakyStore{
		inner:      in,
		failOnCall: 3,
		failErr:    errStoreSentinel,
	}
	w := NewWalker(flaky)
	_, err := w.Walk(context.Background(), central.Tenant, mutation, DirectionBackward, WalkOptions{})
	if !errors.Is(err, errStoreSentinel) {
		t.Fatalf("Walk: err = %v, want errors.Is errStoreSentinel", err)
	}
}

type ctxCancelStore struct {
	inner  *InMemStore
	cancel context.CancelFunc
	calls  int
}

func (s *ctxCancelStore) Put(ctx context.Context, record LinkRecord) error {
	return s.inner.Put(ctx, record)
}
func (s *ctxCancelStore) GetByLinkID(ctx context.Context, tenant, linkID string) (LinkRecord, error) {
	return s.inner.GetByLinkID(ctx, tenant, linkID)
}
func (s *ctxCancelStore) Forward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	s.calls++
	out, err := s.inner.Forward(ctx, tenant, resultID)
	if s.calls == 1 {
		s.cancel()
	}
	return out, err
}
func (s *ctxCancelStore) Backward(ctx context.Context, tenant string, resultID ResultID) ([]LinkRecord, error) {
	return s.inner.Backward(ctx, tenant, resultID)
}
func (s *ctxCancelStore) ByRowHash(ctx context.Context, tenant, rowHash string) ([]LinkRecord, error) {
	return s.inner.ByRowHash(ctx, tenant, rowHash)
}

func TestWalker_HonorsContextCancellation_MidWalk(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := NewInMemStore()
	seed := makeResultID(t, 100)
	m1 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 1)),
		withMutationResultID(makeResultID(t, 1)),
		withDerivedFrom(seed),
	)
	m2 := newValidLinkRecord(t,
		withLinkID(makeLinkID(t, 2)),
		withMutationResultID(makeResultID(t, 2)),
		withDerivedFrom(m1.MutationResultID),
	)
	if err := in.Put(context.Background(), m1); err != nil {
		t.Fatalf("Put m1: %v", err)
	}
	if err := in.Put(context.Background(), m2); err != nil {
		t.Fatalf("Put m2: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	store := &ctxCancelStore{inner: in, cancel: cancel}
	w := NewWalker(store)
	_, err := w.Walk(ctx, m1.Tenant, seed, DirectionForward, WalkOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Walk: err = %v, want errors.Is context.Canceled", err)
	}
}

func TestDirection_String_UnknownIsUnspecified(t *testing.T) {
	cases := []struct {
		d    Direction
		want string
	}{
		{DirectionForward, "forward"},
		{DirectionBackward, "backward"},
		{Direction(0), "unspecified"},
		{Direction(99), "unspecified"},
	}
	for _, tc := range cases {
		if got := tc.d.String(); got != tc.want {
			t.Errorf("Direction(%d).String() = %q, want %q", tc.d, got, tc.want)
		}
	}
}
