package result

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestLimiter_Name_IsCanonical(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1024, MaxRows: 10})
	if got := l.Name(); got != StageNameLimiter {
		t.Fatalf("Name() = %q, want %q", got, StageNameLimiter)
	}
}

func TestLimiter_Apply_UnderCaps_PassesThrough(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1024, MaxRows: 10})
	rows := stringRows("k", "a", "b", "c")
	out, stats, err := l.Apply(context.Background(), rows, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(out, rows) {
		t.Fatalf("rows changed: %#v vs %#v", out, rows)
	}
	if stats.Truncated {
		t.Fatalf("Truncated set when under caps")
	}
	if stats.Cursor != "" {
		t.Fatalf("Cursor set when under caps: %q", stats.Cursor)
	}
}

func TestLimiter_Apply_RowCap_TruncatesAndEmitsCursor(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1 << 30, MaxRows: 2})
	rows := stringRows("k", "a", "b", "c", "d")
	out, stats, err := l.Apply(context.Background(), rows, PolicyMeta{})
	if err == nil {
		t.Fatal("expected RESULT_TOO_LARGE error")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("err = %v, want RESULT_TOO_LARGE", err)
	}
	if len(out) != 2 {
		t.Fatalf("out len = %d, want 2", len(out))
	}
	if !stats.Truncated {
		t.Fatalf("Truncated not set")
	}
	if stats.Cursor == "" {
		t.Fatalf("Cursor empty")
	}
}

func TestLimiter_Apply_ByteCap_TruncatesAndEmitsCursor(t *testing.T) {
	t.Parallel()
	rows := stringRows("k", strings.Repeat("a", 100), strings.Repeat("b", 100), strings.Repeat("c", 100))
	l := NewLimiter(LimitsConfig{MaxBytes: 150, MaxRows: 1 << 30})
	out, stats, err := l.Apply(context.Background(), rows, PolicyMeta{})
	if err == nil {
		t.Fatal("expected RESULT_TOO_LARGE error")
	}
	ce, ok := err.(*core.Error)
	if !ok || ce.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("err = %v, want RESULT_TOO_LARGE", err)
	}
	if len(out) != 1 {
		t.Fatalf("out len = %d, want 1", len(out))
	}
	if !stats.Truncated {
		t.Fatalf("Truncated not set")
	}
}

func TestLimiter_Apply_Defaults_AppliedWhenLimitsZero(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{})
	if l.Limits().MaxBytes != 4*1024*1024 {
		t.Fatalf("default MaxBytes = %d, want 4 MiB", l.Limits().MaxBytes)
	}
	if l.Limits().MaxRows != 1000 {
		t.Fatalf("default MaxRows = %d, want 1000", l.Limits().MaxRows)
	}
}

func TestLimiter_Apply_RoundTripCursor_AdvancesOffset(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1 << 30, MaxRows: 2})
	rows := stringRows("k", "a", "b", "c", "d", "e")
	_, stats, err := l.Apply(context.Background(), rows, PolicyMeta{})
	if err == nil {
		t.Fatal("expected truncation error")
	}
	off, ok := DecodeCursor(stats.Cursor)
	if !ok {
		t.Fatalf("cursor undecodable: %q", stats.Cursor)
	}
	if off != 2 {
		t.Fatalf("offset = %d, want 2", off)
	}
}

func TestLimiter_Apply_ContextCancel_ReturnsCtxErr(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1024, MaxRows: 10})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := l.Apply(ctx, stringRows("k", "a"), PolicyMeta{})
	if err == nil {
		t.Fatal("expected ctx error, got nil")
	}
}

func TestLimiter_Apply_EmptyInput_NoError(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1024, MaxRows: 10})
	out, stats, err := l.Apply(context.Background(), nil, PolicyMeta{})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("out = %v, want empty", out)
	}
	if stats.Truncated {
		t.Fatalf("Truncated set on empty input")
	}
}

func TestLimiter_Apply_DoesNotMutateInputRows(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1 << 30, MaxRows: 1})
	rows := stringRows("k", "a", "b", "c")
	snap := make([]Row, len(rows))
	for i, r := range rows {
		snap[i] = r.Copy()
	}
	_, _, _ = l.Apply(context.Background(), rows, PolicyMeta{})
	if !reflect.DeepEqual(rows, snap) {
		t.Fatalf("input mutated")
	}
}

func TestLimiter_Apply_PolicyMetaOverride_HonoursPerRequestLimits(t *testing.T) {
	t.Parallel()
	l := NewLimiter(LimitsConfig{MaxBytes: 1 << 30, MaxRows: 10})
	rows := stringRows("k", "a", "b", "c")
	_, _, err := l.Apply(context.Background(), rows, PolicyMeta{Limits: LimitsConfig{MaxBytes: 1 << 30, MaxRows: 1}})
	if err == nil {
		t.Fatal("expected truncation under per-request limit")
	}
}

func TestStageStats_Truncated_OrSemantics(t *testing.T) {
	t.Parallel()
	a := StageStats{Truncated: true}
	b := StageStats{Truncated: false}
	if !a.Merge(b).Truncated {
		t.Fatal("Merge(true, false).Truncated must be true")
	}
	if !b.Merge(a).Truncated {
		t.Fatal("Merge(false, true).Truncated must be true")
	}
	if (b.Merge(b)).Truncated {
		t.Fatal("Merge(false, false).Truncated must be false")
	}
}

func TestStageStats_Cursor_LastNonEmptyWins(t *testing.T) {
	t.Parallel()
	a := StageStats{Cursor: "first"}
	b := StageStats{Cursor: ""}
	if got := a.Merge(b).Cursor; got != "first" {
		t.Fatalf("Merge(a,b).Cursor = %q, want first", got)
	}
	if got := b.Merge(a).Cursor; got != "first" {
		t.Fatalf("Merge(b,a).Cursor = %q, want first", got)
	}
	c := StageStats{Cursor: "second"}
	if got := a.Merge(c).Cursor; got != "second" {
		t.Fatalf("Merge(a,c).Cursor = %q, want second (last non-empty wins)", got)
	}
}

func TestEncodeDecodeCursor_RoundTrip(t *testing.T) {
	t.Parallel()
	for _, off := range []int64{0, 1, 12345, 1 << 20} {
		c := EncodeCursor(off)
		got, ok := DecodeCursor(c)
		if !ok {
			t.Fatalf("decode failed for off=%d cursor=%q", off, c)
		}
		if got != off {
			t.Fatalf("round-trip off = %d, want %d", got, off)
		}
	}
}

func TestDecodeCursor_InvalidString_ReturnsNotOK(t *testing.T) {
	t.Parallel()
	if _, ok := DecodeCursor("not-base64-!"); ok {
		t.Fatal("invalid cursor decoded as ok")
	}
	if _, ok := DecodeCursor(""); ok {
		t.Fatal("empty cursor decoded as ok")
	}
}
