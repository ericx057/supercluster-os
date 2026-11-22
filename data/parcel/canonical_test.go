package parcel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func baseAccess() Access {
	return Access{
		Source:  "postgres-main",
		Schema:  "public",
		Table:   "orders",
		Columns: []string{"id", "total"},
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "status",
			Values: []core.FilterValue{core.NewStringFilterValue("open")},
		}},
		Residual: []core.FilterNode{{
			Op:     core.FilterOpGt,
			Field:  "total",
			Values: []core.FilterValue{core.NewInt64FilterValue(0)},
		}},
		Limit: 100,
	}
}

func baseParcel() Parcel {
	return Parcel{
		V:        Version,
		Tenant:   "tenant-a",
		Bearer:   "bearer-a",
		Redeemer: "redeemer-a",
		Workflow: "workflow-a",
		Accesses: AccessSet{baseAccess()},
		Hop:      1,
		Exp:      time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func parcelWithAccess(a Access) Parcel {
	p := baseParcel()
	p.Accesses = AccessSet{a}
	return p
}

func TestCanonical_ParcelFieldChangesBytes(t *testing.T) {
	base := baseParcel()
	baseBytes, err := base.Canonical()
	if err != nil {
		t.Fatalf("base Canonical: %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(Parcel) Parcel
		wantErr bool
	}{
		{"v", func(p Parcel) Parcel { p.V = p.V + 1; return p }, true},
		{"tenant", func(p Parcel) Parcel { p.Tenant = "tenant-b"; return p }, false},
		{"bearer", func(p Parcel) Parcel { p.Bearer = "bearer-b"; return p }, false},
		{"redeemer", func(p Parcel) Parcel { p.Redeemer = "redeemer-b"; return p }, false},
		{"redeemer_cleared", func(p Parcel) Parcel { p.Redeemer = ""; return p }, false},
		{"workflow", func(p Parcel) Parcel { p.Workflow = "workflow-b"; return p }, false},
		{"hop", func(p Parcel) Parcel { p.Hop = p.Hop + 1; return p }, false},
		{"exp", func(p Parcel) Parcel { p.Exp = p.Exp.Add(time.Hour); return p }, false},
		{"accesses", func(p Parcel) Parcel {
			a := baseAccess()
			a.Source = "postgres-other"
			p.Accesses = AccessSet{a}
			return p
		}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mb, err := tt.mutate(base).Canonical()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected Canonical to reject mutated %s, got bytes instead", tt.name)
				}
				return
			}
			if err != nil {
				t.Fatalf("mutated Canonical: %v", err)
			}
			if bytes.Equal(baseBytes, mb) {
				t.Fatalf("changing %s did not change canonical bytes", tt.name)
			}
		})
	}
}

func TestCanonical_AccessFieldChangesBytes(t *testing.T) {
	base := parcelWithAccess(baseAccess())
	baseBytes, err := base.Canonical()
	if err != nil {
		t.Fatalf("base Canonical: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(Access) Access
	}{
		{"source", func(a Access) Access { a.Source = "postgres-other"; return a }},
		{"schema", func(a Access) Access { a.Schema = "other_schema"; return a }},
		{"table", func(a Access) Access { a.Table = "line_items"; return a }},
		{"columns", func(a Access) Access { a.Columns = []string{"id"}; return a }},
		{"limit", func(a Access) Access { a.Limit = 50; return a }},
		{"filter", func(a Access) Access {
			a.Filter = core.FilterDoc{Root: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "status",
				Values: []core.FilterValue{core.NewStringFilterValue("closed")},
			}}
			return a
		}},
		{"residual", func(a Access) Access {
			a.Residual = []core.FilterNode{{
				Op:     core.FilterOpLt,
				Field:  "total",
				Values: []core.FilterValue{core.NewInt64FilterValue(1)},
			}}
			return a
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mb, err := parcelWithAccess(tt.mutate(baseAccess())).Canonical()
			if err != nil {
				t.Fatalf("mutated Canonical: %v", err)
			}
			if bytes.Equal(baseBytes, mb) {
				t.Fatalf("changing %s did not change canonical bytes", tt.name)
			}
		})
	}
}

func TestCanonical_BearerAndHopDistinguish(t *testing.T) {
	base := baseParcel()
	baseBytes, err := base.Canonical()
	if err != nil {
		t.Fatalf("base Canonical: %v", err)
	}

	bearerChanged := base
	bearerChanged.Bearer = "a-completely-different-bearer"
	bb, err := bearerChanged.Canonical()
	if err != nil {
		t.Fatalf("bearer-changed Canonical: %v", err)
	}
	if bytes.Equal(baseBytes, bb) {
		t.Fatal("parcels differing only in Bearer canonicalized identically")
	}

	hopChanged := base
	hopChanged.Hop = base.Hop + 1
	hb, err := hopChanged.Canonical()
	if err != nil {
		t.Fatalf("hop-changed Canonical: %v", err)
	}
	if bytes.Equal(baseBytes, hb) {
		t.Fatal("parcels differing only in Hop canonicalized identically")
	}
}

func TestCanonical_AccessOrderDoesNotMatter(t *testing.T) {
	a1 := baseAccess()
	a2 := baseAccess()
	a2.Source = "second-source"

	forward := baseParcel()
	forward.Accesses = AccessSet{a1, a2}
	reversed := baseParcel()
	reversed.Accesses = AccessSet{a2, a1}

	fb, err := forward.Canonical()
	if err != nil {
		t.Fatalf("forward Canonical: %v", err)
	}
	rb, err := reversed.Canonical()
	if err != nil {
		t.Fatalf("reversed Canonical: %v", err)
	}
	if !bytes.Equal(fb, rb) {
		t.Fatal("reordering the same Accesses changed canonical bytes")
	}
}

func linkedParcel() Parcel {
	p := baseParcel()
	p.Accesses = AccessSet{{Source: "crm"}, {Source: "hr"}}
	p.Links = []Link{{Name: "crm_hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "crm_id"}}
	return p
}

func TestCanonical_LinkChangesTheBytesAndTheDigest(t *testing.T) {
	base := linkedParcel()
	changed := base
	changed.Links = []Link{{Name: "crm_hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "other_id"}}

	baseBytes, err := base.Canonical()
	if err != nil {
		t.Fatalf("base Canonical: %v", err)
	}
	changedBytes, err := changed.Canonical()
	if err != nil {
		t.Fatalf("changed Canonical: %v", err)
	}
	if bytes.Equal(baseBytes, changedBytes) {
		t.Fatal("changing a link field did not change canonical bytes")
	}

	s := mustSealer(t, testKey())
	baseDigest, err := s.Digest(base)
	if err != nil {
		t.Fatalf("base Digest: %v", err)
	}
	changedDigest, err := s.Digest(changed)
	if err != nil {
		t.Fatalf("changed Digest: %v", err)
	}
	if baseDigest == changedDigest {
		t.Fatal("changing a link field did not change the digest")
	}
}

func TestCanonical_LinkNameIsCovered(t *testing.T) {
	base := linkedParcel()
	changed := base
	changed.Links = []Link{{Name: "different_name", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "crm_id"}}

	baseBytes, err := base.Canonical()
	if err != nil {
		t.Fatalf("base Canonical: %v", err)
	}
	changedBytes, err := changed.Canonical()
	if err != nil {
		t.Fatalf("changed Canonical: %v", err)
	}
	if bytes.Equal(baseBytes, changedBytes) {
		t.Fatal("changing only the link Name did not change canonical bytes")
	}

	s := mustSealer(t, testKey())
	baseDigest, err := s.Digest(base)
	if err != nil {
		t.Fatalf("base Digest: %v", err)
	}
	changedDigest, err := s.Digest(changed)
	if err != nil {
		t.Fatalf("changed Digest: %v", err)
	}
	if baseDigest == changedDigest {
		t.Fatal("changing only the link Name did not change the digest")
	}
}

func TestCanonical_WrongVersionRejected(t *testing.T) {
	p := baseParcel()
	p.V = Version + 1
	if b, err := p.Canonical(); !errors.Is(err, ErrWrongVersion) || b != nil {
		t.Fatalf("Canonical() = (%v, %v), want (nil, ErrWrongVersion)", b, err)
	}
}

func TestCanonical_RejectsInvalidParcelBeforeEncoding(t *testing.T) {
	p := baseParcel()
	p.Tenant = ""
	b, err := p.Canonical()
	if !errors.Is(err, ErrEmptyTenant) {
		t.Fatalf("Canonical() error = %v, want ErrEmptyTenant", err)
	}
	if b != nil {
		t.Fatalf("Canonical() bytes = %v, want nil on invalid parcel", b)
	}
}

func TestCanonical_FilterOperatorsNeverCollide(t *testing.T) {
	leaf := func(op core.FilterOp, field string, values ...core.FilterValue) core.FilterNode {
		return core.FilterNode{Op: op, Field: field, Values: values}
	}

	docs := map[string]core.FilterDoc{
		"unspecified": {Root: core.FilterNode{}},
		"eq":          {Root: leaf(core.FilterOpEq, "status", core.NewStringFilterValue("open"))},
		"ne":          {Root: leaf(core.FilterOpNe, "status", core.NewStringFilterValue("open"))},
		"lt":          {Root: leaf(core.FilterOpLt, "total", core.NewInt64FilterValue(10))},
		"le":          {Root: leaf(core.FilterOpLe, "total", core.NewInt64FilterValue(10))},
		"gt":          {Root: leaf(core.FilterOpGt, "total", core.NewInt64FilterValue(10))},
		"ge":          {Root: leaf(core.FilterOpGe, "total", core.NewInt64FilterValue(10))},
		"in":          {Root: leaf(core.FilterOpIn, "region", core.NewStringFilterValue("us"), core.NewStringFilterValue("eu"))},
		"not_in":      {Root: leaf(core.FilterOpNotIn, "region", core.NewStringFilterValue("us"), core.NewStringFilterValue("eu"))},
		"exists":      {Root: leaf(core.FilterOpExists, "deleted_at")},
		"regex":       {Root: leaf(core.FilterOpRegex, "email", core.NewStringFilterValue("^a"))},
		"between":     {Root: leaf(core.FilterOpBetween, "total", core.NewInt64FilterValue(1), core.NewInt64FilterValue(100))},
		"and": {Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
			leaf(core.FilterOpEq, "status", core.NewStringFilterValue("open")),
			leaf(core.FilterOpGt, "total", core.NewInt64FilterValue(0)),
		}}},
		"or": {Root: core.FilterNode{Op: core.FilterOpOr, Children: []core.FilterNode{
			leaf(core.FilterOpEq, "status", core.NewStringFilterValue("open")),
			leaf(core.FilterOpEq, "status", core.NewStringFilterValue("pending")),
		}}},
		"not": {Root: core.FilterNode{Op: core.FilterOpNot, Children: []core.FilterNode{
			leaf(core.FilterOpEq, "status", core.NewStringFilterValue("closed")),
		}}},
		"nested_and_or_not": {Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{
			{Op: core.FilterOpNot, Children: []core.FilterNode{
				leaf(core.FilterOpEq, "status", core.NewStringFilterValue("closed")),
			}},
			{Op: core.FilterOpOr, Children: []core.FilterNode{
				leaf(core.FilterOpGt, "total", core.NewInt64FilterValue(100)),
				leaf(core.FilterOpLt, "total", core.NewInt64FilterValue(0)),
			}},
		}}},
	}

	seen := make(map[string]string, len(docs))
	for name, doc := range docs {
		a := baseAccess()
		a.Filter = doc
		b, err := parcelWithAccess(a).Canonical()
		if err != nil {
			t.Fatalf("%s: Canonical: %v", name, err)
		}
		key := string(b)
		if other, ok := seen[key]; ok {
			t.Fatalf("filter %q and %q canonicalized identically", name, other)
		}
		seen[key] = name
	}
}

func TestCanonical_FilterValueKindsNeverCollide(t *testing.T) {
	values := map[string]core.FilterValue{
		"unspecified": {},
		"string":      core.NewStringFilterValue("1"),
		"int64":       core.NewInt64FilterValue(1),
		"float64":     core.NewFloat64FilterValue(1),
		"bool":        core.NewBoolFilterValue(true),
		"bytes":       core.NewBytesFilterValue([]byte("1")),
		"time":        core.NewTimeFilterValue(time.Unix(1, 0)),
		"null":        core.NewNullFilterValue(),
	}

	seen := make(map[string]string, len(values))
	for name, v := range values {
		a := baseAccess()
		a.Filter = core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "x",
			Values: []core.FilterValue{v},
		}}
		b, err := parcelWithAccess(a).Canonical()
		if err != nil {
			t.Fatalf("%s: Canonical: %v", name, err)
		}
		key := string(b)
		if other, ok := seen[key]; ok {
			t.Fatalf("value kind %q and %q canonicalized identically", name, other)
		}
		seen[key] = name
	}
}

func TestCanonical_PrefixBoundariesAreUnambiguous(t *testing.T) {
	t.Run("source_schema_boundary", func(t *testing.T) {
		a := baseAccess()
		a.Source, a.Schema = "ab", ""
		b := baseAccess()
		b.Source, b.Schema = "a", "b"

		ab, err := a.canonical()
		if err != nil {
			t.Fatalf("a.canonical: %v", err)
		}
		bb, err := b.canonical()
		if err != nil {
			t.Fatalf("b.canonical: %v", err)
		}
		if bytes.Equal(ab, bb) {
			t.Fatal(`Source="ab",Schema="" collided with Source="a",Schema="b"`)
		}
	})

	t.Run("columns_boundary", func(t *testing.T) {
		a := baseAccess()
		a.Columns = []string{"ab"}
		b := baseAccess()
		b.Columns = []string{"a", "b"}

		ab, err := a.canonical()
		if err != nil {
			t.Fatalf("a.canonical: %v", err)
		}
		bb, err := b.canonical()
		if err != nil {
			t.Fatalf("b.canonical: %v", err)
		}
		if bytes.Equal(ab, bb) {
			t.Fatal(`Columns=["ab"] collided with Columns=["a","b"]`)
		}
	})

	t.Run("bearer_redeemer_boundary", func(t *testing.T) {
		a := baseParcel()
		a.Bearer, a.Redeemer = "ab", ""
		b := baseParcel()
		b.Bearer, b.Redeemer = "a", "b"

		ab, err := a.Canonical()
		if err != nil {
			t.Fatalf("a.Canonical: %v", err)
		}
		bb, err := b.Canonical()
		if err != nil {
			t.Fatalf("b.Canonical: %v", err)
		}
		if bytes.Equal(ab, bb) {
			t.Fatal(`Bearer="ab",Redeemer="" collided with Bearer="a",Redeemer="b"`)
		}
	})

	t.Run("filter_child_vs_residual", func(t *testing.T) {
		node := core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "status",
			Values: []core.FilterValue{core.NewStringFilterValue("open")},
		}

		a := baseAccess()
		a.Filter = core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd, Children: []core.FilterNode{node}}}
		a.Residual = nil

		b := baseAccess()
		b.Filter = core.FilterDoc{Root: core.FilterNode{Op: core.FilterOpAnd}}
		b.Residual = []core.FilterNode{node}

		ab, err := a.canonical()
		if err != nil {
			t.Fatalf("a.canonical: %v", err)
		}
		bb, err := b.canonical()
		if err != nil {
			t.Fatalf("b.canonical: %v", err)
		}
		if bytes.Equal(ab, bb) {
			t.Fatal("node-as-Filter-child collided with the same node moved to Residual")
		}
	})
}

func TestCanonical_TimeEncodingSurvivesUnixNanoWraparound(t *testing.T) {
	expA, err := time.Parse(time.RFC3339Nano, "2026-01-01T00:00:00Z")
	if err != nil {
		t.Fatalf("parse expA: %v", err)
	}
	expB, err := time.Parse(time.RFC3339Nano, "2610-07-22T23:34:33.709551616Z")
	if err != nil {
		t.Fatalf("parse expB: %v", err)
	}

	pA := baseParcel()
	pA.Exp = expA
	pB := baseParcel()
	pB.Exp = expB

	bA, err := pA.Canonical()
	if err != nil {
		t.Fatalf("pA.Canonical: %v", err)
	}
	bB, err := pB.Canonical()
	if err != nil {
		t.Fatalf("pB.Canonical: %v", err)
	}
	if bytes.Equal(bA, bB) {
		t.Fatal("Exp values ~584.55 years apart (a UnixNano int64 wraparound pair) canonicalized identically")
	}

	checkTime, err := time.Parse(time.RFC3339, "2026-06-01T00:00:00Z")
	if err != nil {
		t.Fatalf("parse checkTime: %v", err)
	}
	if !pA.Expired(checkTime) {
		t.Fatal("expected the 2026 Exp to be expired by 2026-06-01")
	}
	if pB.Expired(checkTime) {
		t.Fatal("expected the 2610 Exp to not be expired by 2026-06-01")
	}
}

func assertParcelsEqual(t *testing.T, got, want Parcel) {
	t.Helper()
	if got.V != want.V || got.Tenant != want.Tenant || got.Bearer != want.Bearer ||
		got.Redeemer != want.Redeemer || got.Workflow != want.Workflow || got.Hop != want.Hop {
		t.Fatalf("Decode round trip: got %+v, want %+v", got, want)
	}
	if !got.Exp.Equal(want.Exp) {
		t.Fatalf("Decode round trip Exp: got %v, want %v", got.Exp, want.Exp)
	}
	if !reflect.DeepEqual(got.Accesses, want.Accesses) {
		t.Fatalf("Decode round trip Accesses: got %+v, want %+v", got.Accesses, want.Accesses)
	}
}

func TestDecode_RoundTrip(t *testing.T) {
	minimal := parcelWithAccess(Access{Source: "postgres-main"})

	multi := baseParcel()
	second := baseAccess()
	second.Source = "second-source"
	multi.Accesses = AccessSet{second, baseAccess()}

	allKinds := baseAccess()
	allKinds.Filter = core.FilterDoc{Root: core.FilterNode{
		Op: core.FilterOpAnd,
		Children: []core.FilterNode{
			{Op: core.FilterOpEq, Field: "a", Values: []core.FilterValue{core.NewStringFilterValue("x")}},
			{Op: core.FilterOpNot, Children: []core.FilterNode{
				{Op: core.FilterOpExists, Field: "b"},
			}},
		},
	}}
	allKinds.Residual = []core.FilterNode{{
		Op:    core.FilterOpIn,
		Field: "kinds",
		Values: []core.FilterValue{
			{},
			core.NewNullFilterValue(),
			core.NewStringFilterValue("s"),
			core.NewInt64FilterValue(-5),
			core.NewFloat64FilterValue(3.14),
			core.NewBoolFilterValue(true),
			core.NewBoolFilterValue(false),
			core.NewBytesFilterValue([]byte{1, 2, 3}),
			core.NewTimeFilterValue(time.Unix(1700000000, 123456789).UTC()),
		},
	}}

	noRedeemer := baseParcel()
	noRedeemer.Redeemer = ""

	tests := []struct {
		name string
		p    Parcel
	}{
		{"full featured", baseParcel()},
		{"no redeemer (an ordinary Issue/Handoff parcel)", noRedeemer},
		{"empty-but-legal access fields", minimal},
		{"multiple distinct accesses", multi},
		{"every filter value kind and nested children", parcelWithAccess(allKinds)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := tt.p.Canonical()
			if err != nil {
				t.Fatalf("Canonical: %v", err)
			}
			got, err := Decode(b)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}

			want := tt.p
			want.Accesses = tt.p.Accesses.Normalize()
			assertParcelsEqual(t, got, want)
		})
	}
}

func TestDecode_RoundTripsLinks(t *testing.T) {
	tests := []struct {
		name string
		p    Parcel
	}{
		{"with a link", linkedParcel()},
		{"no links", baseParcel()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := tt.p.Canonical()
			if err != nil {
				t.Fatalf("Canonical: %v", err)
			}
			got, err := Decode(b)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !reflect.DeepEqual(got.Links, tt.p.Links) {
				t.Fatalf("Decode round trip Links: got %+v, want %+v", got.Links, tt.p.Links)
			}
		})
	}
}

func linkCountOffset(t *testing.T, valid []byte) int {
	t.Helper()
	d := &decoder{buf: valid}
	if _, err := d.readInt64(); err != nil {
		t.Fatalf("readInt64 (V): %v", err)
	}
	for i := 0; i < 4; i++ {
		if _, err := d.readString(); err != nil {
			t.Fatalf("readString (field %d): %v", i, err)
		}
	}
	accessCount, err := d.readCount()
	if err != nil {
		t.Fatalf("readCount (accesses): %v", err)
	}
	for i := int64(0); i < accessCount; i++ {
		if _, err := d.readBytes(); err != nil {
			t.Fatalf("readBytes (access %d): %v", i, err)
		}
	}
	return d.pos
}

func TestDecode_TruncatedLinksBlockIsRejected(t *testing.T) {
	p := linkedParcel()
	valid, err := p.Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}
	if _, err := Decode(valid); err != nil {
		t.Fatalf("control: clean buffer failed to decode: %v", err)
	}

	countOffset := linkCountOffset(t, valid)
	d := &decoder{buf: valid, pos: countOffset}
	linkCount, err := d.readCount()
	if err != nil {
		t.Fatalf("readCount (links): %v", err)
	}
	if linkCount != 1 {
		t.Fatalf("test setup bug: expected exactly one link, got %d", linkCount)
	}

	overclaimed := append([]byte(nil), valid...)
	binary.BigEndian.PutUint64(overclaimed[countOffset:countOffset+8], 2)

	got, gotErr := Decode(overclaimed)
	if !errors.Is(gotErr, ErrTruncated) {
		t.Fatalf("Decode() error = %v, want ErrTruncated", gotErr)
	}
	if !reflect.DeepEqual(got, Parcel{}) {
		t.Fatalf("Decode() returned a non-zero Parcel alongside an error: %+v", got)
	}
}

func TestDecode_NegativeLinkCountIsRejected(t *testing.T) {
	valid, err := linkedParcel().Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}

	countOffset := linkCountOffset(t, valid)
	corrupted := append([]byte(nil), valid...)
	binary.BigEndian.PutUint64(corrupted[countOffset:countOffset+8], 1<<63)

	got, gotErr := Decode(corrupted)
	if !errors.Is(gotErr, ErrMalformedCanonical) {
		t.Fatalf("Decode() error = %v, want ErrMalformedCanonical", gotErr)
	}
	if !reflect.DeepEqual(got, Parcel{}) {
		t.Fatalf("Decode() returned a non-zero Parcel alongside an error: %+v", got)
	}
}

func findSoleOccurrence(b []byte, want int64) (offset, count int) {
	var pattern [8]byte
	binary.BigEndian.PutUint64(pattern[:], uint64(want))
	offset = -1
	for i := 0; i+8 <= len(b); i++ {
		if bytes.Equal(b[i:i+8], pattern[:]) {
			if offset == -1 {
				offset = i
			}
			count++
		}
	}
	return offset, count
}

func TestDecode_RejectsCorruption(t *testing.T) {
	valid, err := baseParcel().Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}

	p := baseParcel()
	accessCountOffset := 8 + (8 + len(p.Tenant)) + (8 + len(p.Bearer)) +
		(8 + len(p.Redeemer)) + (8 + len(p.Workflow))

	blobLenOffset := accessCountOffset + 8
	origBlobLen := binary.BigEndian.Uint64(valid[blobLenOffset : blobLenOffset+8])
	blobEnd := blobLenOffset + 8 + int(origBlobLen)
	trailingInsideBlob := append([]byte(nil), valid[:blobEnd]...)
	trailingInsideBlob = append(trailingInsideBlob, 0xAA, 0xBB, 0xCC)
	trailingInsideBlob = append(trailingInsideBlob, valid[blobEnd:]...)
	binary.BigEndian.PutUint64(trailingInsideBlob[blobLenOffset:blobLenOffset+8], origBlobLen+3)

	boolFixture, err := parcelWithAccess(Access{
		Source: "s",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "f",
			Values: []core.FilterValue{core.NewBoolFilterValue(true)},
		}},
	}).Canonical()
	if err != nil {
		t.Fatalf("bool fixture Canonical: %v", err)
	}
	boolTagOffset, boolTagCount := findSoleOccurrence(boolFixture, int64(core.FilterKindBool))
	if boolTagCount != 1 {
		t.Fatalf("test setup bug: FilterKindBool tag appears %d times in bool fixture, want exactly 1", boolTagCount)
	}
	badBoolPayload := append([]byte(nil), boolFixture...)
	badBoolPayload[boolTagOffset+8] = 2

	kindFixture, err := parcelWithAccess(Access{
		Source: "s",
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "f",
			Values: []core.FilterValue{core.NewStringFilterValue("v")},
		}},
	}).Canonical()
	if err != nil {
		t.Fatalf("kind fixture Canonical: %v", err)
	}
	kindTagOffset, kindTagCount := findSoleOccurrence(kindFixture[8:], int64(core.FilterKindString))
	if kindTagCount != 1 {
		t.Fatalf("test setup bug: FilterKindString tag appears %d times in kind fixture, want exactly 1", kindTagCount)
	}
	kindTagOffset += 8
	badFilterKind := append([]byte(nil), kindFixture...)
	binary.BigEndian.PutUint64(badFilterKind[kindTagOffset:kindTagOffset+8], 99)

	tests := []struct {
		name    string
		corrupt func([]byte) []byte
		wantErr error
	}{
		{"empty input", func([]byte) []byte { return nil }, nil},
		{"truncated within V", func(b []byte) []byte { return b[:4] }, nil},
		{"truncated within tenant length prefix", func(b []byte) []byte { return b[:10] }, nil},
		{"truncated mid access-count field", func(b []byte) []byte {
			return b[:accessCountOffset+4]
		}, nil},
		{"truncated last byte (mid Exp)", func(b []byte) []byte { return b[:len(b)-1] }, nil},
		{"length prefix exceeds remaining buffer", func(b []byte) []byte {
			out := append([]byte(nil), b...)
			remaining := uint64(len(out) - 16)
			binary.BigEndian.PutUint64(out[8:16], remaining+1)
			return out
		}, ErrTruncated},
		{"length prefix claims huge allocation", func(b []byte) []byte {
			out := append([]byte(nil), b...)
			binary.BigEndian.PutUint64(out[8:16], 1<<62)
			return out
		}, ErrTruncated},
		{"negative length prefix (high bit set)", func(b []byte) []byte {
			out := append([]byte(nil), b...)
			binary.BigEndian.PutUint64(out[8:16], 1<<63)
			return out
		}, ErrTruncated},
		{"access count disagrees with bytes present", func(b []byte) []byte {
			out := append([]byte(nil), b...)
			binary.BigEndian.PutUint64(out[accessCountOffset:accessCountOffset+8], 2)
			return out
		}, nil},
		{"negative access count", func(b []byte) []byte {
			out := append([]byte(nil), b...)
			binary.BigEndian.PutUint64(out[accessCountOffset:accessCountOffset+8], 1<<63)
			return out
		}, ErrMalformedCanonical},
		{"trailing garbage", func(b []byte) []byte {
			return append(append([]byte(nil), b...), 0xFF, 0xFF, 0xFF)
		}, ErrTrailingBytes},
		{"access blob has 3 trailing bytes inside its own declared length", func([]byte) []byte {
			return trailingInsideBlob
		}, ErrTrailingBytes},
		{"filter value bool payload byte is neither 0 nor 1", func([]byte) []byte {
			return badBoolPayload
		}, ErrMalformedCanonical},
		{"filter value kind tag is unrecognized", func([]byte) []byte {
			return badFilterKind
		}, ErrMalformedCanonical},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("Decode panicked on %q: %v", tt.name, r)
				}
			}()

			corrupted := tt.corrupt(valid)
			got, err := Decode(corrupted)
			if err == nil {
				t.Fatalf("Decode(%q) succeeded on corrupted input, want error", tt.name)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("Decode(%q) error = %v, want errors.Is(err, %v)", tt.name, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, Parcel{}) {
				t.Fatalf("Decode(%q) returned a non-zero Parcel alongside an error: %+v", tt.name, got)
			}
		})
	}
}
