package result

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestScrubber_RedactsCreditCardFollowedByExpiry(t *testing.T) {
	s := NewScrubber(DefaultPatterns(), 0)
	rows := []Row{{
		Columns: []Column{{
			Name:  "note",
			Kind:  KindString,
			Value: Value{StringVal: "card 4111 1111 1111 1111 08/29"},
		}},
	}}
	out, _, err := s.Apply(context.Background(), rows, PolicyMeta{Region: "us"})
	if err != nil {
		t.Fatal(err)
	}
	got := out[0].Columns[0].Value.StringVal
	if strings.Contains(got, "4111") {
		t.Fatalf("credit card leaked when followed by expiry: %q", got)
	}
}

func TestMemoryKeyring_FirstRotateEmitterPanicDoesNotDeadlock(t *testing.T) {
	panicked := false
	kr := NewMemoryKeyring(func(_ RotationEvent) {
		if !panicked {
			panicked = true
			panic("boom")
		}
	})
	key := make([]byte, 32)
	func() {
		defer func() { _ = recover() }()
		_, _ = kr.Rotate("t1", key)
	}()
	v, err := kr.Rotate("t1", key)
	if err != nil || v != 1 {
		t.Fatalf("second Rotate after panic = (%d, %v), want (1, nil)", v, err)
	}
}

func TestRowFilter_NaNAndNonStringRegex(t *testing.T) {
	rf := NewRowFilter()
	rows := []Row{{
		Columns: []Column{
			{Name: "score", Kind: KindFloat64, Value: Value{Float64Val: math.NaN()}},
			{Name: "count", Kind: KindInt64, Value: Value{Int64Val: 42}},
		},
	}}
	fv10 := core.NewFloat64FilterValue(10)
	out, _, err := rf.Apply(context.Background(), rows, PolicyMeta{
		RowFilter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpLe, Field: "score", Values: []core.FilterValue{fv10}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 0 {
		t.Fatalf("NaN <= 10 matched %d rows, want 0", len(out))
	}

	fvRe := core.NewStringFilterValue("^$")
	out2, _, err := rf.Apply(context.Background(), rows, PolicyMeta{
		RowFilter: core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpRegex, Field: "count", Values: []core.FilterValue{fvRe}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out2) != 0 {
		t.Fatalf("regex ^$ matched int64 column (%d rows), want 0", len(out2))
	}
}

func TestColumnRedactor_NilKeyringDoesNotPanic(t *testing.T) {
	r := NewColumnRedactor(nil, nil)
	rows := []Row{{Columns: []Column{{Name: "email", Kind: KindString, Value: Value{StringVal: "a@b.com"}}}}}
	_, _, err := r.Apply(context.Background(), rows, PolicyMeta{
		Tenant: "t1",
		Rules:  []RedactionRule{{Column: "email", Action: ActionHash}},
	})
	if err == nil {
		t.Fatal("expected error for nil keyring on ActionHash")
	}
}
