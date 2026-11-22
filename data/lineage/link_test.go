package lineage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

func fixedNow() time.Time {
	return time.Date(2026, 5, 24, 12, 0, 0, 0, time.UTC)
}

func withFixedNow(t *testing.T, fixed time.Time) {
	t.Helper()
	prev := nowFn
	nowFn = func() time.Time { return fixed }
	t.Cleanup(func() { nowFn = prev })
}

func mustID(t *testing.T) ResultID {
	t.Helper()
	id, err := NewResultID()
	if err != nil {
		t.Fatalf("NewResultID: %v", err)
	}
	return id
}

func validLinkID() string {
	return "550e8400-e29b-41d4-a716-446655440000"
}

func validInput(t *testing.T) LinkInput {
	t.Helper()
	return LinkInput{
		LinkID:           validLinkID(),
		Tenant:           "tenant-a",
		MutationResultID: mustID(t),
		DerivedFrom:      []ResultID{mustID(t)},
		RowHashes:        nil,
		Source:           "finance_db",
		Operation:        "INSERT",
		Target:           "public.orders",
		Timestamp:        fixedNow(),
	}
}

func TestBuildLinkRecord_Minimal(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord minimal: unexpected err = %v", err)
	}
	if rec.LinkID != in.LinkID {
		t.Fatalf("LinkID = %q, want %q", rec.LinkID, in.LinkID)
	}
	if rec.Tenant != in.Tenant {
		t.Fatalf("Tenant = %q, want %q", rec.Tenant, in.Tenant)
	}
	if rec.MutationResultID != in.MutationResultID {
		t.Fatalf("MutationResultID mismatch")
	}
	if !reflect.DeepEqual(rec.DerivedFrom, in.DerivedFrom) {
		t.Fatalf("DerivedFrom mismatch")
	}
	if rec.Operation != "INSERT" {
		t.Fatalf("Operation = %q, want INSERT", rec.Operation)
	}
}

func TestBuildLinkRecord_MaxDerivedFrom(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.DerivedFrom = make([]ResultID, MaxDerivedFromPerLink)
	for i := range in.DerivedFrom {
		in.DerivedFrom[i] = mustID(t)
	}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord with %d derived_from: %v", MaxDerivedFromPerLink, err)
	}
	if len(rec.DerivedFrom) != MaxDerivedFromPerLink {
		t.Fatalf("len(DerivedFrom) = %d, want %d", len(rec.DerivedFrom), MaxDerivedFromPerLink)
	}
}

func TestBuildLinkRecord_WithOneRowHash(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.RowHashes = []string{strings.Repeat("a", 64)}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord with 1 row hash: %v", err)
	}
	if len(rec.RowHashes) != 1 {
		t.Fatalf("len(RowHashes) = %d, want 1", len(rec.RowHashes))
	}
}

func TestBuildLinkRecord_WithMaxRowHashes(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.RowHashes = make([]string, MaxRowHashesPerLink)
	h := strings.Repeat("0", 64)
	for i := range in.RowHashes {
		in.RowHashes[i] = h
	}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord with %d row hashes: %v", MaxRowHashesPerLink, err)
	}
	if len(rec.RowHashes) != MaxRowHashesPerLink {
		t.Fatalf("len(RowHashes) = %d, want %d", len(rec.RowHashes), MaxRowHashesPerLink)
	}
}

func TestBuildLinkRecord_TimestampEqualsNow(t *testing.T) {
	now := fixedNow()
	withFixedNow(t, now)
	in := validInput(t)
	in.Timestamp = now
	if _, err := BuildLinkRecord(in); err != nil {
		t.Fatalf("BuildLinkRecord ts==now: %v", err)
	}
}

func TestBuildLinkRecord_Failures(t *testing.T) {
	withFixedNow(t, fixedNow())

	over := make([]ResultID, MaxDerivedFromPerLink+1)
	for i := range over {
		over[i] = mustID(t)
	}

	mixed := []ResultID{mustID(t), mustID(t), mustID(t), ResultID("not-a-uuid"), mustID(t)}

	dupID := mustID(t)
	dup := []ResultID{mustID(t), dupID, mustID(t), dupID}

	rowOverCap := make([]string, MaxRowHashesPerLink+1)
	h := strings.Repeat("0", 64)
	for i := range rowOverCap {
		rowOverCap[i] = h
	}

	cases := []struct {
		name       string
		mutate     func(in *LinkInput)
		wantSent   error
		wantSubstr string
	}{
		{
			name:       "empty LinkID",
			mutate:     func(in *LinkInput) { in.LinkID = "" },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "link_id",
		},
		{
			name:       "LinkID not v4",
			mutate:     func(in *LinkInput) { in.LinkID = "550e8400-e29b-11d4-a716-446655440000" },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "link_id",
		},
		{
			name:     "empty Tenant",
			mutate:   func(in *LinkInput) { in.Tenant = "" },
			wantSent: ErrInvalidTenant,
		},
		{
			name:     "tenant too long",
			mutate:   func(in *LinkInput) { in.Tenant = strings.Repeat("x", 257) },
			wantSent: ErrInvalidTenant,
		},
		{
			name:     "tenant contains NUL",
			mutate:   func(in *LinkInput) { in.Tenant = "abc\x00def" },
			wantSent: ErrInvalidTenant,
		},
		{
			name:       "mutation_result_id empty",
			mutate:     func(in *LinkInput) { in.MutationResultID = ResultID("") },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "mutation_result_id",
		},
		{
			name:       "mutation_result_id invalid",
			mutate:     func(in *LinkInput) { in.MutationResultID = ResultID("not-a-uuid") },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "mutation_result_id",
		},
		{
			name:       "derived_from empty",
			mutate:     func(in *LinkInput) { in.DerivedFrom = nil },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "derived_from",
		},
		{
			name:       "derived_from over cap",
			mutate:     func(in *LinkInput) { in.DerivedFrom = over },
			wantSent:   ErrTooManyDerivedFrom,
			wantSubstr: "derived_from",
		},
		{
			name:       "derived_from invalid entry index 3",
			mutate:     func(in *LinkInput) { in.DerivedFrom = mixed },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "derived_from[3]",
		},
		{
			name:       "derived_from duplicate",
			mutate:     func(in *LinkInput) { in.DerivedFrom = dup },
			wantSent:   ErrInvalidResultID,
			wantSubstr: "duplicate",
		},
		{
			name:     "row hash uppercase",
			mutate:   func(in *LinkInput) { in.RowHashes = []string{strings.Repeat("A", 64)} },
			wantSent: ErrInvalidRowHash,
		},
		{
			name:     "row hash wrong length",
			mutate:   func(in *LinkInput) { in.RowHashes = []string{strings.Repeat("a", 63)} },
			wantSent: ErrInvalidRowHash,
		},
		{
			name:     "row hash non-hex char",
			mutate:   func(in *LinkInput) { in.RowHashes = []string{strings.Repeat("g", 64)} },
			wantSent: ErrInvalidRowHash,
		},
		{
			name:     "row hashes over cap",
			mutate:   func(in *LinkInput) { in.RowHashes = rowOverCap },
			wantSent: ErrInvalidRowHash,
		},
		{
			name:       "source empty",
			mutate:     func(in *LinkInput) { in.Source = "" },
			wantSent:   ErrInvalidLinkField,
			wantSubstr: "source",
		},
		{
			name:       "operation empty",
			mutate:     func(in *LinkInput) { in.Operation = "" },
			wantSent:   ErrInvalidLinkField,
			wantSubstr: "operation",
		},
		{
			name:       "operation unknown",
			mutate:     func(in *LinkInput) { in.Operation = "DROP_TABLE" },
			wantSent:   ErrInvalidLinkField,
			wantSubstr: "operation",
		},
		{
			name:       "target empty",
			mutate:     func(in *LinkInput) { in.Target = "" },
			wantSent:   ErrInvalidLinkField,
			wantSubstr: "target",
		},
		{
			name:       "target too long",
			mutate:     func(in *LinkInput) { in.Target = strings.Repeat("x", 513) },
			wantSent:   ErrInvalidLinkField,
			wantSubstr: "target",
		},
		{
			name:       "timestamp zero",
			mutate:     func(in *LinkInput) { in.Timestamp = time.Time{} },
			wantSent:   ErrInvalidTimestamp,
			wantSubstr: "timestamp",
		},
		{
			name: "timestamp non-UTC",
			mutate: func(in *LinkInput) {
				in.Timestamp = fixedNow().In(time.FixedZone("EST", -5*3600))
			},
			wantSent:   ErrInvalidTimestamp,
			wantSubstr: "timestamp",
		},
		{
			name: "timestamp 2 minutes in future",
			mutate: func(in *LinkInput) {
				in.Timestamp = fixedNow().Add(2 * time.Minute)
			},
			wantSent:   ErrInvalidTimestamp,
			wantSubstr: "timestamp",
		},
		{
			name: "timestamp 8 years in past",
			mutate: func(in *LinkInput) {
				in.Timestamp = fixedNow().AddDate(-8, 0, 0)
			},
			wantSent:   ErrInvalidTimestamp,
			wantSubstr: "timestamp",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			in := validInput(t)
			tc.mutate(&in)
			_, err := BuildLinkRecord(in)
			if err == nil {
				t.Fatalf("BuildLinkRecord: nil error, want failure")
			}
			if tc.wantSent != nil && !errors.Is(err, tc.wantSent) {
				t.Fatalf("err = %v; want errors.Is %v", err, tc.wantSent)
			}
			if tc.wantSubstr != "" && !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("err %q does not contain %q", err.Error(), tc.wantSubstr)
			}
		})
	}
}

func TestBuildLinkRecord_DefensivelyCopiesSlices(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.DerivedFrom = []ResultID{mustID(t), mustID(t)}
	in.RowHashes = []string{strings.Repeat("a", 64), strings.Repeat("b", 64)}

	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}

	original := append([]ResultID(nil), rec.DerivedFrom...)
	originalHashes := append([]string(nil), rec.RowHashes...)

	in.DerivedFrom[0] = ResultID("mutated")
	in.RowHashes[0] = "mutated"

	if !reflect.DeepEqual(rec.DerivedFrom, original) {
		t.Fatalf("DerivedFrom mutated through caller slice: got %v, want %v", rec.DerivedFrom, original)
	}
	if !reflect.DeepEqual(rec.RowHashes, originalHashes) {
		t.Fatalf("RowHashes mutated through caller slice: got %v, want %v", rec.RowHashes, originalHashes)
	}
}

func TestLinkRecord_MarshalJSON_RoundTrip(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.RowHashes = []string{strings.Repeat("0", 64), strings.Repeat("1", 64)}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}

	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	got, err := UnmarshalLinkRecord(data)
	if err != nil {
		t.Fatalf("UnmarshalLinkRecord: %v", err)
	}
	if !reflect.DeepEqual(rec, got) {
		t.Fatalf("round-trip mismatch:\n got=%+v\nwant=%+v", got, rec)
	}
}

func TestLinkRecord_MarshalJSON_CanonicalOrder(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.RowHashes = []string{strings.Repeat("0", 64)}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	s := string(data)

	wantOrder := []string{
		`"link_id"`,
		`"tenant"`,
		`"mutation_result_id"`,
		`"derived_from"`,
		`"row_hashes"`,
		`"source"`,
		`"operation"`,
		`"target"`,
		`"ts"`,
	}
	prev := -1
	for _, key := range wantOrder {
		idx := strings.Index(s, key)
		if idx == -1 {
			t.Fatalf("missing key %s in %q", key, s)
		}
		if idx <= prev {
			t.Fatalf("key %s out of order in %q", key, s)
		}
		prev = idx
	}
}

func TestLinkRecord_MarshalJSON_OmitsEmptyRowHashes(t *testing.T) {
	withFixedNow(t, fixedNow())
	rec, err := BuildLinkRecord(validInput(t))
	if err != nil {
		t.Fatalf("BuildLinkRecord: %v", err)
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if bytes.Contains(data, []byte(`"row_hashes"`)) {
		t.Fatalf("expected row_hashes omitted, got %s", data)
	}
}

func TestUnmarshalLinkRecord_Malformed(t *testing.T) {
	_, err := UnmarshalLinkRecord([]byte("{not json"))
	if err == nil {
		t.Fatalf("expected error for malformed JSON")
	}
}

func TestUnmarshalLinkRecord_BadTimestamp(t *testing.T) {
	withFixedNow(t, fixedNow())
	src := `{
		"link_id": "550e8400-e29b-41d4-a716-446655440000",
		"tenant": "tenant-a",
		"mutation_result_id": "550e8400-e29b-41d4-a716-446655440001",
		"derived_from": ["550e8400-e29b-41d4-a716-446655440002"],
		"source": "src",
		"operation": "INSERT",
		"target": "t",
		"ts": "definitely-not-a-time"
	}`
	_, err := UnmarshalLinkRecord([]byte(src))
	if err == nil {
		t.Fatalf("expected error for malformed timestamp")
	}
	if !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("err = %v; want errors.Is ErrInvalidTimestamp", err)
	}
}

func TestBuildLinkRecord_NULInStringFields(t *testing.T) {
	withFixedNow(t, fixedNow())
	for _, field := range []string{"source", "operation", "target"} {
		field := field
		t.Run(field, func(t *testing.T) {
			in := validInput(t)
			switch field {
			case "source":
				in.Source = "ok\x00bad"
			case "operation":
				in.Operation = "IN\x00ERT"
			case "target":
				in.Target = "t\x00\x00"
			}
			_, err := BuildLinkRecord(in)
			if err == nil {
				t.Fatalf("expected NUL rejection for %s", field)
			}
			if !errors.Is(err, ErrInvalidLinkField) {
				t.Fatalf("err = %v; want errors.Is ErrInvalidLinkField", err)
			}
		})
	}
}

func TestUnmarshalLinkRecord_MissingField(t *testing.T) {
	withFixedNow(t, fixedNow())
	src := `{
		"link_id": "550e8400-e29b-41d4-a716-446655440000",
		"tenant": "",
		"mutation_result_id": "550e8400-e29b-41d4-a716-446655440001",
		"derived_from": ["550e8400-e29b-41d4-a716-446655440002"],
		"source": "x",
		"operation": "INSERT",
		"target": "t",
		"ts": "2026-05-24T12:00:00Z"
	}`
	_, err := UnmarshalLinkRecord([]byte(src))
	if err == nil {
		t.Fatalf("expected validation error for empty tenant")
	}
	if !errors.Is(err, ErrInvalidTenant) {
		t.Fatalf("err = %v; want errors.Is ErrInvalidTenant", err)
	}
}

func TestUnmarshalLinkRecord_InvalidRowHash(t *testing.T) {
	withFixedNow(t, fixedNow())
	src := fmt.Sprintf(`{
		"link_id": "550e8400-e29b-41d4-a716-446655440000",
		"tenant": "tenant-a",
		"mutation_result_id": "550e8400-e29b-41d4-a716-446655440001",
		"derived_from": ["550e8400-e29b-41d4-a716-446655440002"],
		"row_hashes": ["%s"],
		"source": "src",
		"operation": "INSERT",
		"target": "t",
		"ts": "2026-05-24T12:00:00Z"
	}`, strings.Repeat("Z", 64))
	_, err := UnmarshalLinkRecord([]byte(src))
	if err == nil {
		t.Fatalf("expected ErrInvalidRowHash, got nil")
	}
	if !errors.Is(err, ErrInvalidRowHash) {
		t.Fatalf("err = %v; want errors.Is ErrInvalidRowHash", err)
	}
}

func TestUnmarshalLinkRecord_RejectsNonUTCInWire(t *testing.T) {
	withFixedNow(t, fixedNow())
	src := `{
		"link_id": "550e8400-e29b-41d4-a716-446655440000",
		"tenant": "tenant-a",
		"mutation_result_id": "550e8400-e29b-41d4-a716-446655440001",
		"derived_from": ["550e8400-e29b-41d4-a716-446655440002"],
		"source": "src",
		"operation": "INSERT",
		"target": "t",
		"ts": "2026-05-24T17:30:00+05:30"
	}`
	_, err := UnmarshalLinkRecord([]byte(src))
	if err == nil {
		t.Fatalf("expected rejection for non-UTC timezone offset in wire")
	}
	if !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("err = %v; want errors.Is ErrInvalidTimestamp", err)
	}
}

func TestIsAllowedOperation_AcceptsCanonicalVerbs(t *testing.T) {
	for _, v := range []string{"SELECT", "GET", "INSERT", "UPDATE", "DELETE", "UPSERT", "BATCH_WRITE"} {
		if !IsAllowedOperation(v) {
			t.Fatalf("IsAllowedOperation(%q) = false, want true", v)
		}
	}
}

func TestIsAllowedOperation_RejectsOthers(t *testing.T) {
	for _, v := range []string{"DROP_TABLE", "insert", "", "TRUNCATE", "select"} {
		if IsAllowedOperation(v) {
			t.Fatalf("IsAllowedOperation(%q) = true, want false", v)
		}
	}
}

func TestAllowedOperationsIsSorted(t *testing.T) {
	ops := AllowedOperations()
	for i := 1; i < len(ops); i++ {
		if ops[i-1] >= ops[i] {
			t.Fatalf("AllowedOperations not strictly ascending at index %d: %q >= %q (full slice: %v)", i, ops[i-1], ops[i], ops)
		}
	}
}

func TestAllowedOperations_LengthAndImmutability(t *testing.T) {
	ops := AllowedOperations()
	if len(ops) != 7 {
		t.Fatalf("len(AllowedOperations) = %d, want 7", len(ops))
	}

	sorted := append([]string(nil), ops...)
	sort.Strings(sorted)
	if !reflect.DeepEqual(ops, sorted) {
		t.Fatalf("AllowedOperations not sorted: got %v, want %v", ops, sorted)
	}

	ops[0] = "MUTATED"
	again := AllowedOperations()
	if again[0] == "MUTATED" {
		t.Fatalf("AllowedOperations returned a shared slice; got %v", again)
	}
}
