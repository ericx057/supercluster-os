package lineage

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
)

type storeFixture struct {
	store *InMemStore
}

func newStoreFixture(t *testing.T) *storeFixture {
	t.Helper()
	withFixedNow(t, fixedNow())
	return &storeFixture{store: NewInMemStore()}
}

func newValidLinkRecord(t *testing.T, opts ...func(*LinkInput)) LinkRecord {
	t.Helper()
	in := validInput(t)
	for _, opt := range opts {
		opt(&in)
	}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord: unexpected err = %v", err)
	}
	return rec
}

func withTenant(t string) func(*LinkInput) {
	return func(in *LinkInput) { in.Tenant = t }
}

func withLinkID(id string) func(*LinkInput) {
	return func(in *LinkInput) { in.LinkID = id }
}

func withMutationResultID(id ResultID) func(*LinkInput) {
	return func(in *LinkInput) { in.MutationResultID = id }
}

func withDerivedFrom(ids ...ResultID) func(*LinkInput) {
	return func(in *LinkInput) { in.DerivedFrom = ids }
}

func withRowHashes(hashes ...string) func(*LinkInput) {
	return func(in *LinkInput) { in.RowHashes = hashes }
}

func makeLinkID(t *testing.T, n int) string {
	t.Helper()
	return fmt.Sprintf("550e8400-e29b-41d4-a716-%012x", n)
}

func makeRowHash(n int) string {
	return fmt.Sprintf("%064x", n)
}

func TestInMemStore_PutThenGet(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t)
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: unexpected err = %v", err)
	}
	got, err := f.store.GetByLinkID(context.Background(), rec.Tenant, rec.LinkID)
	if err != nil {
		t.Fatalf("GetByLinkID: unexpected err = %v", err)
	}
	if !reflect.DeepEqual(got, rec) {
		t.Fatalf("GetByLinkID returned %+v, want %+v", got, rec)
	}
}

func TestInMemStore_Put_RejectsEmptyTenant(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t)
	rec.Tenant = ""
	err := f.store.Put(context.Background(), rec)
	if !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("Put: err = %v, want ErrInvalidTenant", err)
	}
}

func TestInMemStore_Put_RejectsEmptyLinkID(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t)
	rec.LinkID = ""
	err := f.store.Put(context.Background(), rec)
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Put: err = %v, want ErrInvalidResultID", err)
	}
}

func TestInMemStore_Put_RejectsEmptyMutationResultID(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t)
	rec.MutationResultID = ""
	err := f.store.Put(context.Background(), rec)
	if !errors.Is(err, ErrInvalidResultID) {
		t.Fatalf("Put: err = %v, want ErrInvalidResultID", err)
	}
}

func TestInMemStore_Put_Idempotent(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t)
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put first: unexpected err = %v", err)
	}
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put second: unexpected err = %v", err)
	}
	got, err := f.store.GetByLinkID(context.Background(), rec.Tenant, rec.LinkID)
	if err != nil {
		t.Fatalf("GetByLinkID: unexpected err = %v", err)
	}
	if !reflect.DeepEqual(got, rec) {
		t.Fatalf("GetByLinkID after idempotent Put: %+v, want %+v", got, rec)
	}
	fwd, err := f.store.Forward(context.Background(), rec.Tenant, rec.DerivedFrom[0])
	if err != nil {
		t.Fatalf("Forward: unexpected err = %v", err)
	}
	if len(fwd) != 1 {
		t.Fatalf("Forward after idempotent re-emit len = %d, want 1", len(fwd))
	}
}

func TestInMemStore_Put_OverwriteUpdatesIndices(t *testing.T) {
	f := newStoreFixture(t)
	parentA := mustID(t)
	parentB := mustID(t)
	hashA := makeRowHash(1)
	hashB := makeRowHash(2)
	linkID := makeLinkID(t, 1)

	v1 := newValidLinkRecord(t,
		withLinkID(linkID),
		withDerivedFrom(parentA),
		withRowHashes(hashA),
	)
	if err := f.store.Put(context.Background(), v1); err != nil {
		t.Fatalf("Put v1: %v", err)
	}

	newMutation := mustID(t)
	v2 := newValidLinkRecord(t,
		withLinkID(linkID),
		withDerivedFrom(parentB),
		withRowHashes(hashB),
		withMutationResultID(newMutation),
	)
	if err := f.store.Put(context.Background(), v2); err != nil {
		t.Fatalf("Put v2: %v", err)
	}

	fwd, err := f.store.Forward(context.Background(), v2.Tenant, parentA)
	if err != nil {
		t.Fatalf("Forward parentA: %v", err)
	}
	if len(fwd) != 0 {
		t.Fatalf("Forward parentA after overwrite len = %d, want 0", len(fwd))
	}
	fwd, err = f.store.Forward(context.Background(), v2.Tenant, parentB)
	if err != nil {
		t.Fatalf("Forward parentB: %v", err)
	}
	if len(fwd) != 1 || fwd[0].LinkID != linkID {
		t.Fatalf("Forward parentB = %+v, want one entry with linkID=%s", fwd, linkID)
	}
	bwd, err := f.store.Backward(context.Background(), v2.Tenant, v1.MutationResultID)
	if err != nil {
		t.Fatalf("Backward old mutation: %v", err)
	}
	if len(bwd) != 0 {
		t.Fatalf("Backward old mutation len = %d, want 0", len(bwd))
	}
	bwd, err = f.store.Backward(context.Background(), v2.Tenant, newMutation)
	if err != nil {
		t.Fatalf("Backward new mutation: %v", err)
	}
	if len(bwd) != 1 || bwd[0].LinkID != linkID {
		t.Fatalf("Backward newMutation = %+v, want one entry", bwd)
	}
	rh, err := f.store.ByRowHash(context.Background(), v2.Tenant, hashA)
	if err != nil {
		t.Fatalf("ByRowHash hashA: %v", err)
	}
	if len(rh) != 0 {
		t.Fatalf("ByRowHash hashA len = %d, want 0", len(rh))
	}
	rh, err = f.store.ByRowHash(context.Background(), v2.Tenant, hashB)
	if err != nil {
		t.Fatalf("ByRowHash hashB: %v", err)
	}
	if len(rh) != 1 || rh[0].LinkID != linkID {
		t.Fatalf("ByRowHash hashB = %+v, want one entry", rh)
	}
}

func TestInMemStore_GetByLinkID_TenantIsolation(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t, withTenant("tenant-a"))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	_, err := f.store.GetByLinkID(context.Background(), "tenant-b", rec.LinkID)
	if !errors.Is(err, ErrUnknownResultID) {
		t.Fatalf("GetByLinkID cross-tenant err = %v, want ErrUnknownResultID", err)
	}
	if errors.Is(err, ErrCrossTenant) {
		t.Fatalf("GetByLinkID leaked cross-tenant presence via ErrCrossTenant")
	}
}

func TestInMemStore_GetByLinkID_Unknown(t *testing.T) {
	f := newStoreFixture(t)
	_, err := f.store.GetByLinkID(context.Background(), "tenant-a", makeLinkID(t, 99))
	if !errors.Is(err, ErrUnknownResultID) {
		t.Fatalf("GetByLinkID unknown err = %v, want ErrUnknownResultID", err)
	}
}

func TestInMemStore_Forward_FindsAllConsumers(t *testing.T) {
	f := newStoreFixture(t)
	parent := mustID(t)
	wantLinkIDs := []string{
		makeLinkID(t, 1),
		makeLinkID(t, 2),
		makeLinkID(t, 3),
	}
	for _, lid := range wantLinkIDs {
		rec := newValidLinkRecord(t,
			withLinkID(lid),
			withDerivedFrom(parent),
			withMutationResultID(mustID(t)),
		)
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("Put %s: %v", lid, err)
		}
	}
	got, err := f.store.Forward(context.Background(), "tenant-a", parent)
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if len(got) != len(wantLinkIDs) {
		t.Fatalf("Forward returned %d records, want %d", len(got), len(wantLinkIDs))
	}
	gotIDs := make([]string, len(got))
	for i, r := range got {
		gotIDs[i] = r.LinkID
	}
	sort.Strings(gotIDs)
	sort.Strings(wantLinkIDs)
	if !reflect.DeepEqual(gotIDs, wantLinkIDs) {
		t.Fatalf("Forward link IDs = %v, want %v", gotIDs, wantLinkIDs)
	}
}

func TestInMemStore_Forward_Empty(t *testing.T) {
	f := newStoreFixture(t)
	missing := mustID(t)
	got, err := f.store.Forward(context.Background(), "tenant-a", missing)
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("Forward len = %d, want 0", len(got))
	}
}

func TestInMemStore_Forward_TenantIsolation(t *testing.T) {
	f := newStoreFixture(t)
	parent := mustID(t)
	rec := newValidLinkRecord(t, withTenant("tenant-a"), withDerivedFrom(parent))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := f.store.Forward(context.Background(), "tenant-b", parent)
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("Forward cross-tenant len = %d, want 0", len(got))
	}
}

func TestInMemStore_Backward_FindsProducer(t *testing.T) {
	f := newStoreFixture(t)
	mutation := mustID(t)
	rec := newValidLinkRecord(t, withMutationResultID(mutation))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := f.store.Backward(context.Background(), rec.Tenant, mutation)
	if err != nil {
		t.Fatalf("Backward: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("Backward len = %d, want 1", len(got))
	}
	if got[0].LinkID != rec.LinkID {
		t.Fatalf("Backward LinkID = %s, want %s", got[0].LinkID, rec.LinkID)
	}
}

func TestInMemStore_Backward_Empty(t *testing.T) {
	f := newStoreFixture(t)
	missing := mustID(t)
	got, err := f.store.Backward(context.Background(), "tenant-a", missing)
	if err != nil {
		t.Fatalf("Backward: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("Backward len = %d, want 0", len(got))
	}
}

func TestInMemStore_Backward_TenantIsolation(t *testing.T) {
	f := newStoreFixture(t)
	mutation := mustID(t)
	rec := newValidLinkRecord(t, withTenant("tenant-a"), withMutationResultID(mutation))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := f.store.Backward(context.Background(), "tenant-b", mutation)
	if err != nil {
		t.Fatalf("Backward: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("Backward cross-tenant len = %d, want 0", len(got))
	}
}

func TestInMemStore_ByRowHash_FindsAllRefs(t *testing.T) {
	f := newStoreFixture(t)
	sharedHash := makeRowHash(7)
	wantLinkIDs := []string{
		makeLinkID(t, 11),
		makeLinkID(t, 12),
	}
	for _, lid := range wantLinkIDs {
		rec := newValidLinkRecord(t,
			withLinkID(lid),
			withMutationResultID(mustID(t)),
			withRowHashes(sharedHash, makeRowHash(99)),
		)
		if err := f.store.Put(context.Background(), rec); err != nil {
			t.Fatalf("Put %s: %v", lid, err)
		}
	}
	got, err := f.store.ByRowHash(context.Background(), "tenant-a", sharedHash)
	if err != nil {
		t.Fatalf("ByRowHash: %v", err)
	}
	if len(got) != len(wantLinkIDs) {
		t.Fatalf("ByRowHash len = %d, want %d", len(got), len(wantLinkIDs))
	}
	gotIDs := make([]string, len(got))
	for i, r := range got {
		gotIDs[i] = r.LinkID
	}
	sort.Strings(gotIDs)
	sort.Strings(wantLinkIDs)
	if !reflect.DeepEqual(gotIDs, wantLinkIDs) {
		t.Fatalf("ByRowHash link IDs = %v, want %v", gotIDs, wantLinkIDs)
	}
}

func TestInMemStore_ByRowHash_Empty(t *testing.T) {
	f := newStoreFixture(t)
	got, err := f.store.ByRowHash(context.Background(), "tenant-a", makeRowHash(42))
	if err != nil {
		t.Fatalf("ByRowHash: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("ByRowHash len = %d, want 0", len(got))
	}
}

func TestInMemStore_ByRowHash_TenantIsolation(t *testing.T) {
	f := newStoreFixture(t)
	hash := makeRowHash(33)
	rec := newValidLinkRecord(t, withTenant("tenant-a"), withRowHashes(hash))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := f.store.ByRowHash(context.Background(), "tenant-b", hash)
	if err != nil {
		t.Fatalf("ByRowHash: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("ByRowHash cross-tenant len = %d, want 0", len(got))
	}
}

func TestInMemStore_Put_DefensiveCopy(t *testing.T) {
	f := newStoreFixture(t)
	parent := mustID(t)
	rec := newValidLinkRecord(t, withDerivedFrom(parent))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if len(rec.DerivedFrom) > 0 {
		rec.DerivedFrom[0] = ResultID("ffffffff-ffff-4fff-8fff-ffffffffffff")
	}
	if len(rec.RowHashes) > 0 {
		rec.RowHashes[0] = makeRowHash(0xDEAD)
	}
	got, err := f.store.Forward(context.Background(), rec.Tenant, parent)
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("Forward after caller mutation len = %d, want 1", len(got))
	}
}

func TestInMemStore_Get_DefensiveCopy(t *testing.T) {
	f := newStoreFixture(t)
	parent := mustID(t)
	hash := makeRowHash(5)
	rec := newValidLinkRecord(t, withDerivedFrom(parent), withRowHashes(hash))
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := f.store.GetByLinkID(context.Background(), rec.Tenant, rec.LinkID)
	if err != nil {
		t.Fatalf("GetByLinkID: %v", err)
	}
	if len(got.DerivedFrom) > 0 {
		got.DerivedFrom[0] = ResultID("zzzz")
	}
	if len(got.RowHashes) > 0 {
		got.RowHashes[0] = "tampered"
	}
	clean, err := f.store.GetByLinkID(context.Background(), rec.Tenant, rec.LinkID)
	if err != nil {
		t.Fatalf("GetByLinkID second: %v", err)
	}
	if clean.DerivedFrom[0] != parent {
		t.Fatalf("DerivedFrom[0] mutated through Get: %s", clean.DerivedFrom[0])
	}
	if clean.RowHashes[0] != hash {
		t.Fatalf("RowHashes[0] mutated through Get: %s", clean.RowHashes[0])
	}
}

func TestInMemStore_HonorsContextCancellation(t *testing.T) {
	f := newStoreFixture(t)
	rec := newValidLinkRecord(t)
	if err := f.store.Put(context.Background(), rec); err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := f.store.Put(ctx, rec); !errors.Is(err, context.Canceled) {
		t.Fatalf("Put cancelled ctx: err = %v, want context.Canceled", err)
	}
	if _, err := f.store.GetByLinkID(ctx, rec.Tenant, rec.LinkID); !errors.Is(err, context.Canceled) {
		t.Fatalf("GetByLinkID cancelled ctx: err = %v, want context.Canceled", err)
	}
	if _, err := f.store.Forward(ctx, rec.Tenant, rec.DerivedFrom[0]); !errors.Is(err, context.Canceled) {
		t.Fatalf("Forward cancelled ctx: err = %v, want context.Canceled", err)
	}
	if _, err := f.store.Backward(ctx, rec.Tenant, rec.MutationResultID); !errors.Is(err, context.Canceled) {
		t.Fatalf("Backward cancelled ctx: err = %v, want context.Canceled", err)
	}
	if _, err := f.store.ByRowHash(ctx, rec.Tenant, makeRowHash(1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("ByRowHash cancelled ctx: err = %v, want context.Canceled", err)
	}
}

func TestInMemStore_ConcurrentPutsAndReadsAreRaceFree(t *testing.T) {
	withFixedNow(t, fixedNow())
	store := NewInMemStore()

	const n = 100
	type seeded struct {
		rec    LinkRecord
		parent ResultID
	}
	seedSet := make([]seeded, n)
	parent := mustID(t)
	for i := 0; i < n; i++ {
		rec := newValidLinkRecord(t,
			withLinkID(makeLinkID(t, i)),
			withDerivedFrom(parent),
			withMutationResultID(mustID(t)),
		)
		seedSet[i] = seeded{rec: rec, parent: parent}
	}

	const workers = 8
	var wg sync.WaitGroup
	jobs := make(chan int, n)
	for i := 0; i < n; i++ {
		jobs <- i
	}
	close(jobs)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				rec := seedSet[i].rec
				if err := store.Put(context.Background(), rec); err != nil {
					t.Errorf("concurrent Put: %v", err)
					return
				}
				if _, err := store.Forward(context.Background(), rec.Tenant, seedSet[i].parent); err != nil {
					t.Errorf("concurrent Forward: %v", err)
					return
				}
				if _, err := store.Backward(context.Background(), rec.Tenant, rec.MutationResultID); err != nil {
					t.Errorf("concurrent Backward: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	got, err := store.Forward(context.Background(), "tenant-a", parent)
	if err != nil {
		t.Fatalf("final Forward: %v", err)
	}
	if len(got) != n {
		t.Fatalf("final Forward len = %d, want %d", len(got), n)
	}
}
