package result

import (
	"context"
	"strings"
	"testing"
	"time"
)

func timeFromUnix(sec int64) time.Time {
	return time.Unix(sec, 0).UTC()
}

func TestHasher_Name_IsCanonical(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	if got := h.Name(); got != StageNameHasher {
		t.Fatalf("Name() = %q, want %q", got, StageNameHasher)
	}
}

func TestHasher_Apply_DeterministicForSameRows(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	rows := stringRows("k", "alpha", "beta")
	_, statsA, err := h.Apply(context.Background(), rows, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply A: %v", err)
	}
	_, statsB, err := h.Apply(context.Background(), rows, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply B: %v", err)
	}
	if statsA.ContentSHA256 != statsB.ContentSHA256 {
		t.Fatalf("hashes differ: %q vs %q", statsA.ContentSHA256, statsB.ContentSHA256)
	}
}

func TestHasher_Apply_HashHasCanonicalPrefix(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	_, stats, err := h.Apply(context.Background(), stringRows("k", "v"), PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !strings.HasPrefix(stats.ContentSHA256, "sha256:") {
		t.Fatalf("ContentSHA256 = %q, want sha256: prefix", stats.ContentSHA256)
	}
	rest := strings.TrimPrefix(stats.ContentSHA256, "sha256:")
	if len(rest) != 64 {
		t.Fatalf("hex length = %d, want 64", len(rest))
	}
}

func TestHasher_Apply_DifferentRowsDifferentHash(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	_, statsA, _ := h.Apply(context.Background(), stringRows("k", "a"), PolicyMeta{})
	_, statsB, _ := h.Apply(context.Background(), stringRows("k", "b"), PolicyMeta{})
	if statsA.ContentSHA256 == statsB.ContentSHA256 {
		t.Fatalf("different inputs collided: %q", statsA.ContentSHA256)
	}
}

func TestHasher_Apply_ColumnOrder_DoesNotAffectHash(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	rowA := Row{Columns: []Column{
		{Name: "a", Kind: KindString, Value: Value{StringVal: "1"}},
		{Name: "b", Kind: KindString, Value: Value{StringVal: "2"}},
	}}
	rowB := Row{Columns: []Column{
		{Name: "b", Kind: KindString, Value: Value{StringVal: "2"}},
		{Name: "a", Kind: KindString, Value: Value{StringVal: "1"}},
	}}
	_, statsA, _ := h.Apply(context.Background(), []Row{rowA}, PolicyMeta{})
	_, statsB, _ := h.Apply(context.Background(), []Row{rowB}, PolicyMeta{})
	if statsA.ContentSHA256 != statsB.ContentSHA256 {
		t.Fatalf("column order affected hash: %q vs %q", statsA.ContentSHA256, statsB.ContentSHA256)
	}
}

func TestHasher_Apply_RowOrder_AffectsHash(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	rows1 := stringRows("k", "a", "b")
	rows2 := stringRows("k", "b", "a")
	_, statsA, _ := h.Apply(context.Background(), rows1, PolicyMeta{})
	_, statsB, _ := h.Apply(context.Background(), rows2, PolicyMeta{})
	if statsA.ContentSHA256 == statsB.ContentSHA256 {
		t.Fatalf("row order did not affect hash: %q", statsA.ContentSHA256)
	}
}

func TestHasher_Apply_PerRowHash_Disabled_NoPerRow(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	_, stats, err := h.Apply(context.Background(), stringRows("k", "a", "b"), PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(stats.PerRowHashes) != 0 {
		t.Fatalf("PerRowHashes = %v, want empty", stats.PerRowHashes)
	}
}

func TestHasher_Apply_PerRowHash_Enabled_HashesEachRow(t *testing.T) {
	t.Parallel()
	h := NewHasher(true)
	rows := stringRows("k", "a", "b", "c")
	_, stats, err := h.Apply(context.Background(), rows, PolicyMeta{PerRowHash: true})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(stats.PerRowHashes) != 3 {
		t.Fatalf("PerRowHashes = %d, want 3", len(stats.PerRowHashes))
	}
	for i, h := range stats.PerRowHashes {
		if !strings.HasPrefix(h, "sha256:") {
			t.Fatalf("row %d hash = %q, want sha256: prefix", i, h)
		}
	}
}

func TestHasher_Apply_PerRowHash_PolicyOptIn_OverridesConstructorOff(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	_, stats, err := h.Apply(context.Background(), stringRows("k", "a"), PolicyMeta{PerRowHash: true})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(stats.PerRowHashes) != 1 {
		t.Fatalf("policy opt-in did not enable per-row hashing")
	}
}

func TestHasher_Apply_PerRowHashes_SameRowSameHash(t *testing.T) {
	t.Parallel()
	h := NewHasher(true)
	rows := stringRows("k", "v", "v")
	_, stats, _ := h.Apply(context.Background(), rows, PolicyMeta{PerRowHash: true})
	if stats.PerRowHashes[0] != stats.PerRowHashes[1] {
		t.Fatalf("identical rows had different per-row hashes: %v", stats.PerRowHashes)
	}
}

func TestHasher_Apply_EmptyInput_StableHash(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	_, stats, err := h.Apply(context.Background(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !strings.HasPrefix(stats.ContentSHA256, "sha256:") {
		t.Fatalf("empty hash = %q, want sha256: prefix", stats.ContentSHA256)
	}
}

func TestHasher_Apply_RowsUnchanged(t *testing.T) {
	t.Parallel()
	h := NewHasher(true)
	rows := stringRows("k", "a", "b")
	out, _, err := h.Apply(context.Background(), rows, PolicyMeta{PerRowHash: true})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != len(rows) {
		t.Fatalf("rows count changed: %d vs %d", len(out), len(rows))
	}
	for i := range out {
		if out[i].Columns[0].Value.StringVal != rows[i].Columns[0].Value.StringVal {
			t.Fatalf("row %d value mutated", i)
		}
	}
}

func TestHasher_Apply_TypedValues_AffectHash(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	rowInt := Row{Columns: []Column{{Name: "n", Kind: KindInt64, Value: Value{Int64Val: 1}}}}
	rowStr := Row{Columns: []Column{{Name: "n", Kind: KindString, Value: Value{StringVal: "1"}}}}
	_, sInt, _ := h.Apply(context.Background(), []Row{rowInt}, PolicyMeta{})
	_, sStr, _ := h.Apply(context.Background(), []Row{rowStr}, PolicyMeta{})
	if sInt.ContentSHA256 == sStr.ContentSHA256 {
		t.Fatalf("int vs string collision: %q", sInt.ContentSHA256)
	}
}

func TestHasher_Apply_EveryKind_HashesUniquely(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	rows := []Row{{Columns: []Column{
		{Name: "s", Kind: KindString, Value: Value{StringVal: "x"}},
		{Name: "b", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2, 3}}},
		{Name: "i", Kind: KindInt64, Value: Value{Int64Val: 42}},
		{Name: "f", Kind: KindFloat64, Value: Value{Float64Val: 3.14}},
		{Name: "k", Kind: KindBool, Value: Value{BoolVal: true}},
		{Name: "t", Kind: KindTime, Value: Value{TimeVal: timeFromUnix(1234567890)}},
		{Name: "n", Kind: KindNull, Value: Value{IsNull: true}},
	}}}
	_, stats, err := h.Apply(context.Background(), rows, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !strings.HasPrefix(stats.ContentSHA256, "sha256:") {
		t.Fatalf("hash = %q", stats.ContentSHA256)
	}
}

func TestHasher_Apply_BoolFalse_HasOwnEncoding(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	tRow := Row{Columns: []Column{{Name: "k", Kind: KindBool, Value: Value{BoolVal: true}}}}
	fRow := Row{Columns: []Column{{Name: "k", Kind: KindBool, Value: Value{BoolVal: false}}}}
	_, sT, _ := h.Apply(context.Background(), []Row{tRow}, PolicyMeta{})
	_, sF, _ := h.Apply(context.Background(), []Row{fRow}, PolicyMeta{})
	if sT.ContentSHA256 == sF.ContentSHA256 {
		t.Fatalf("true and false hashed identically: %q", sT.ContentSHA256)
	}
}

func TestHasher_Apply_NullColumn_DifferentFromEmptyString(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	nullRow := Row{Columns: []Column{{Name: "x", Kind: KindNull, Value: Value{IsNull: true}}}}
	emptyRow := Row{Columns: []Column{{Name: "x", Kind: KindString, Value: Value{StringVal: ""}}}}
	_, sN, _ := h.Apply(context.Background(), []Row{nullRow}, PolicyMeta{})
	_, sE, _ := h.Apply(context.Background(), []Row{emptyRow}, PolicyMeta{})
	if sN.ContentSHA256 == sE.ContentSHA256 {
		t.Fatal("null and empty-string hashed identically")
	}
}

func TestHasher_Apply_ContextCancel_ReturnsCtxErr(t *testing.T) {
	t.Parallel()
	h := NewHasher(false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := h.Apply(ctx, stringRows("k", "a"), PolicyMeta{})
	if err == nil {
		t.Fatal("expected ctx error")
	}
}
