package sdkwire_test

import (
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

func TestMutationRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   core.Mutation
	}{
		{
			name: "insert_full_record",
			in: core.Mutation{
				Source: "postgres-prod",
				Verb:   core.MutationVerbInsert,
				Target: "users",
				Record: map[string]core.FilterValue{
					"id":         core.NewStringFilterValue("u-001"),
					"email":      core.NewStringFilterValue("alice@example.com"),
					"age":        core.NewInt64FilterValue(33),
					"score":      core.NewFloat64FilterValue(99.5),
					"active":     core.NewBoolFilterValue(true),
					"created_at": core.NewTimeFilterValue(time.Unix(1700000000, 0).UTC()),
					"avatar":     core.NewBytesFilterValue([]byte{0xde, 0xad, 0xbe, 0xef}),
					"deleted":    core.NewNullFilterValue(),
				},
				IdempotencyKey: "idem-insert-aaa",
				Deadline:       1500 * time.Millisecond,
			},
		},
		{
			name: "update_with_conditions",
			in: core.Mutation{
				Source: "src-1",
				Verb:   core.MutationVerbUpdate,
				Target: "users",
				Record: map[string]core.FilterValue{
					"email": core.NewStringFilterValue("bob@example.com"),
				},
				IdempotencyKey: "idem-update-bbb",
				Conditions: core.FilterDoc{
					Root: core.FilterNode{
						Op:    core.FilterOpEq,
						Field: "id",
						Values: []core.FilterValue{
							core.NewStringFilterValue("u-001"),
						},
					},
				},
			},
		},
		{
			name: "upsert_with_expected_version",
			in: core.Mutation{
				Source: "src-1",
				Verb:   core.MutationVerbUpsert,
				Target: "tbl",
				Record: map[string]core.FilterValue{
					"id":  core.NewStringFilterValue("u-002"),
					"hit": core.NewInt64FilterValue(1),
				},
				IdempotencyKey:  "idem-upsert-ccc",
				ExpectedVersion: 7,
			},
		},
		{
			name: "delete_conditions_only",
			in: core.Mutation{
				Source: "src-1",
				Verb:   core.MutationVerbDelete,
				Target: "users",
				Conditions: core.FilterDoc{
					Root: core.FilterNode{
						Op:    core.FilterOpEq,
						Field: "id",
						Values: []core.FilterValue{
							core.NewStringFilterValue("u-099"),
						},
					},
				},
				IdempotencyKey: "idem-delete-ddd",
			},
		},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p, err := sdkwire.MutationToProto(c.in)
			if err != nil {
				t.Fatalf("MutationToProto: %v", err)
			}
			out, err := sdkwire.MutationFromProto(p)
			if err != nil {
				t.Fatalf("MutationFromProto: %v", err)
			}
			equalMutation(t, "round_trip", c.in, out)
			if out.IdempotencyKey != c.in.IdempotencyKey {
				t.Errorf("idempotency_key dropped: in=%q out=%q",
					c.in.IdempotencyKey, out.IdempotencyKey)
			}
		})
	}
}

func TestMutationFromProtoNil(t *testing.T) {
	t.Parallel()
	_, err := sdkwire.MutationFromProto(nil)
	if err == nil {
		t.Fatalf("MutationFromProto(nil): expected error; got nil")
	}
}

func TestConvertMutation_DerivedFrom_RoundTrips(t *testing.T) {
	t.Parallel()
	in := core.Mutation{
		Source:         "src-1",
		Verb:           core.MutationVerbInsert,
		Target:         "audit_log",
		IdempotencyKey: "idem-derived-001",
		DerivedFrom:    []string{"uuid-a", "uuid-b"},
	}
	p, err := sdkwire.MutationToProto(in)
	if err != nil {
		t.Fatalf("MutationToProto: %v", err)
	}
	out, err := sdkwire.MutationFromProto(p)
	if err != nil {
		t.Fatalf("MutationFromProto: %v", err)
	}
	if len(out.DerivedFrom) != 2 || out.DerivedFrom[0] != "uuid-a" || out.DerivedFrom[1] != "uuid-b" {
		t.Fatalf("derived_from mismatch: got %v want [uuid-a uuid-b]", out.DerivedFrom)
	}
}

func TestConvertMutation_DerivedFrom_EmptySlice_RoundTripsAsEmpty(t *testing.T) {
	t.Parallel()
	in := core.Mutation{
		Source:         "src-1",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "idem-empty-001",
		DerivedFrom:    []string{},
	}
	p, err := sdkwire.MutationToProto(in)
	if err != nil {
		t.Fatalf("MutationToProto: %v", err)
	}
	out, err := sdkwire.MutationFromProto(p)
	if err != nil {
		t.Fatalf("MutationFromProto: %v", err)
	}
	if len(out.DerivedFrom) != 0 {
		t.Fatalf("derived_from len mismatch: got %d want 0", len(out.DerivedFrom))
	}
}

func TestConvertMutation_DerivedFrom_Nil_RoundTripsAsNil(t *testing.T) {
	t.Parallel()
	in := core.Mutation{
		Source:         "src-1",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "idem-nil-001",
		DerivedFrom:    nil,
	}
	p, err := sdkwire.MutationToProto(in)
	if err != nil {
		t.Fatalf("MutationToProto: %v", err)
	}
	out, err := sdkwire.MutationFromProto(p)
	if err != nil {
		t.Fatalf("MutationFromProto: %v", err)
	}
	if len(out.DerivedFrom) != 0 {
		t.Fatalf("derived_from on nil input: got %v want nil/empty", out.DerivedFrom)
	}
}

func TestConvertMutation_DerivedFrom_PreservesOrder(t *testing.T) {
	t.Parallel()
	in := core.Mutation{
		Source:         "src-1",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "idem-order-001",
		DerivedFrom:    []string{"A", "B", "C"},
	}
	p, err := sdkwire.MutationToProto(in)
	if err != nil {
		t.Fatalf("MutationToProto: %v", err)
	}
	out, err := sdkwire.MutationFromProto(p)
	if err != nil {
		t.Fatalf("MutationFromProto: %v", err)
	}
	want := []string{"A", "B", "C"}
	if len(out.DerivedFrom) != len(want) {
		t.Fatalf("len mismatch: got %d want %d", len(out.DerivedFrom), len(want))
	}
	for i := range want {
		if out.DerivedFrom[i] != want[i] {
			t.Fatalf("derived_from[%d]: got %q want %q", i, out.DerivedFrom[i], want[i])
		}
	}
}

func TestConvertMutation_DerivedFrom_HandlesLongList(t *testing.T) {
	t.Parallel()
	const n = 100
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		ids[i] = "uuid-" + itoaInt(i)
	}
	in := core.Mutation{
		Source:         "src-1",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "idem-long-001",
		DerivedFrom:    ids,
	}
	p, err := sdkwire.MutationToProto(in)
	if err != nil {
		t.Fatalf("MutationToProto: %v", err)
	}
	out, err := sdkwire.MutationFromProto(p)
	if err != nil {
		t.Fatalf("MutationFromProto: %v", err)
	}
	if len(out.DerivedFrom) != n {
		t.Fatalf("len mismatch: got %d want %d", len(out.DerivedFrom), n)
	}
	for i := 0; i < n; i++ {
		if out.DerivedFrom[i] != ids[i] {
			t.Fatalf("derived_from[%d]: got %q want %q", i, out.DerivedFrom[i], ids[i])
		}
	}
}

func TestConvertMutation_DerivedFrom_HandlesEmptyStringEntry(t *testing.T) {
	t.Parallel()
	in := core.Mutation{
		Source:         "src-1",
		Verb:           core.MutationVerbInsert,
		Target:         "tbl",
		IdempotencyKey: "idem-empty-entry-001",
		DerivedFrom:    []string{"valid-uuid", ""},
	}
	p, err := sdkwire.MutationToProto(in)
	if err != nil {
		t.Fatalf("MutationToProto: %v", err)
	}
	out, err := sdkwire.MutationFromProto(p)
	if err != nil {
		t.Fatalf("MutationFromProto: %v", err)
	}
	if len(out.DerivedFrom) != 2 {
		t.Fatalf("len mismatch: got %d want 2", len(out.DerivedFrom))
	}
	if out.DerivedFrom[0] != "valid-uuid" || out.DerivedFrom[1] != "" {
		t.Fatalf("derived_from mismatch: got %v want [valid-uuid \"\"]", out.DerivedFrom)
	}
}

func TestConvertMutation_DerivedFrom_TooManyEntries(t *testing.T) {
	t.Parallel()
	const overCap = 1025
	ids := make([]string, overCap)
	for i := 0; i < overCap; i++ {
		ids[i] = "uuid-" + itoaInt(i)
	}
	p := &sdkwire.Mutation{
		Source:         "src-1",
		Verb:           sdkwire.Mutation_VERB_INSERT,
		Target:         "tbl",
		IdempotencyKey: "idem-over-001",
		DerivedFrom:    ids,
	}
	_, err := sdkwire.MutationFromProto(p)
	if err == nil {
		t.Fatalf("MutationFromProto: expected error on %d entries; got nil", overCap)
	}
}
