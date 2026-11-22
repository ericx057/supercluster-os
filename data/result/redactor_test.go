package result

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type staticSummariser struct {
	out []byte
}

func (s staticSummariser) Summarise(_ context.Context, _ string, _ []byte) ([]byte, error) {
	cp := make([]byte, len(s.out))
	copy(cp, s.out)
	return cp, nil
}

type failingSummariser struct {
	err error
}

func (s failingSummariser) Summarise(_ context.Context, _ string, _ []byte) ([]byte, error) {
	return nil, s.err
}

type recordingSummariser struct {
	mu      sync.Mutex
	tenant  string
	payload []byte
	out     []byte
}

func (s *recordingSummariser) Summarise(_ context.Context, tenant string, in []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tenant = tenant
	cp := make([]byte, len(in))
	copy(cp, in)
	s.payload = cp
	rcp := make([]byte, len(s.out))
	copy(rcp, s.out)
	return rcp, nil
}

func newKeyring(t *testing.T, tenants ...string) Keyring {
	t.Helper()
	kr := NewMemoryKeyring(nil)
	for _, tn := range tenants {
		if _, err := kr.Rotate(tn, testKey("secret-"+tn)); err != nil {
			t.Fatalf("seed Rotate(%s): %v", tn, err)
		}
	}
	return kr
}

func TestRedactor_Name_IsCanonical(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t), nil)
	if got := r.Name(); got != StageNameRedactor {
		t.Errorf("Name() = %q, want %q", got, StageNameRedactor)
	}
}

func TestRedactor_ActionNone_PassThrough(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{
		{Columns: []Column{
			{Name: "id", Kind: KindInt64, Value: Value{Int64Val: 1}},
			{Name: "name", Kind: KindString, Value: Value{StringVal: "alice"}},
		}},
	}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "name", Action: ActionNone},
	}}

	out, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(out, in) {
		t.Errorf("pass-through changed rows:\n in=%#v\nout=%#v", in, out)
	}
	if len(stats.ColumnsRedacted) != 0 {
		t.Errorf("ColumnsRedacted = %v, want empty", stats.ColumnsRedacted)
	}
}

func TestRedactor_ActionHash_Deterministic(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{
		{Columns: []Column{{Name: "email", Kind: KindString, Value: Value{StringVal: "alice@example.com"}}}},
		{Columns: []Column{{Name: "email", Kind: KindString, Value: Value{StringVal: "alice@example.com"}}}},
	}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "email", Action: ActionHash},
	}}

	out, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
	h1 := out[0].Columns[0].Value.StringVal
	h2 := out[1].Columns[0].Value.StringVal
	if h1 == "" || h1 != h2 {
		t.Errorf("hashes not deterministic: h1=%q h2=%q", h1, h2)
	}
	if h1 == "alice@example.com" {
		t.Errorf("hash output equals input value: %q", h1)
	}
	if !reflect.DeepEqual(stats.ColumnsRedacted, []string{"email"}) {
		t.Errorf("ColumnsRedacted = %v, want [email]", stats.ColumnsRedacted)
	}
	if out[0].Columns[0].Kind != KindString {
		t.Errorf("Kind = %v, want KindString", out[0].Columns[0].Kind)
	}
}

func TestRedactor_ActionMask_SSN_LastFour(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "ssn", Action: ActionMask, MaskPattern: MaskPatternSSN},
	}}

	cases := []struct {
		in   string
		want string
	}{
		{"123-45-6789", "***-**-6789"},
		{"abc", "***"},
		{"", "***"},
		{"12", "***"},
	}
	for _, tc := range cases {
		in := []Row{{Columns: []Column{{Name: "ssn", Kind: KindString, Value: Value{StringVal: tc.in}}}}}
		out, _, err := r.Apply(context.Background(), in, meta)
		if err != nil {
			t.Fatalf("Apply(%q): %v", tc.in, err)
		}
		got := out[0].Columns[0].Value.StringVal
		if got != tc.want {
			t.Errorf("mask SSN(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRedactor_ActionMask_CreditCard_LastFour(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "cc", Action: ActionMask, MaskPattern: MaskPatternCreditCard},
	}}

	cases := []struct {
		in   string
		want string
	}{
		{"4111-1111-1111-1234", "****-****-****-1234"},
		{"4111111111111234", "****-****-****-1234"},
		{"123", "****"},
		{"", "****"},
	}
	for _, tc := range cases {
		in := []Row{{Columns: []Column{{Name: "cc", Kind: KindString, Value: Value{StringVal: tc.in}}}}}
		out, _, err := r.Apply(context.Background(), in, meta)
		if err != nil {
			t.Fatalf("Apply(%q): %v", tc.in, err)
		}
		got := out[0].Columns[0].Value.StringVal
		if got != tc.want {
			t.Errorf("mask CC(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRedactor_ActionMask_Email_KeepInitials(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "em", Action: ActionMask, MaskPattern: MaskPatternEmail},
	}}

	cases := []struct {
		in   string
		want string
	}{
		{"alice@example.com", "a***@e***.com"},
		{"bob@foo.org", "b***@f***.org"},
		{"not-an-email", "***"},
		{"@no-local.com", "***"},
		{"no-at-sign", "***"},
		{"a@b", "***"},
	}
	for _, tc := range cases {
		in := []Row{{Columns: []Column{{Name: "em", Kind: KindString, Value: Value{StringVal: tc.in}}}}}
		out, _, err := r.Apply(context.Background(), in, meta)
		if err != nil {
			t.Fatalf("Apply(%q): %v", tc.in, err)
		}
		got := out[0].Columns[0].Value.StringVal
		if got != tc.want {
			t.Errorf("mask email(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRedactor_ActionMask_Generic_Default(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{{Name: "n", Kind: KindString, Value: Value{StringVal: "anything"}}}}}

	for _, pat := range []string{"", MaskPatternGeneric} {
		meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
			{Column: "n", Action: ActionMask, MaskPattern: pat},
		}}
		out, _, err := r.Apply(context.Background(), in, meta)
		if err != nil {
			t.Fatalf("Apply(pat=%q): %v", pat, err)
		}
		got := out[0].Columns[0].Value.StringVal
		if got != "***" {
			t.Errorf("mask generic(pat=%q) = %q, want %q", pat, got, "***")
		}
	}
}

func TestRedactor_ActionNull_PreservesColumnName(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "salary", Kind: KindInt64, Value: Value{Int64Val: 100000}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "salary", Action: ActionNull},
	}}

	out, _, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	col := out[0].Columns[0]
	if col.Name != "salary" {
		t.Errorf("Name lost: got %q", col.Name)
	}
	if col.Kind != KindNull {
		t.Errorf("Kind = %v, want KindNull", col.Kind)
	}
	if !col.Value.IsNull {
		t.Errorf("IsNull = false, want true")
	}
	if col.Value.Int64Val != 0 || col.Value.StringVal != "" {
		t.Errorf("residual scalar values left: %+v", col.Value)
	}
}

func TestRedactor_ActionDrop_RemovesColumn(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "id", Kind: KindInt64, Value: Value{Int64Val: 1}},
		{Name: "secret", Kind: KindString, Value: Value{StringVal: "shh"}},
		{Name: "name", Kind: KindString, Value: Value{StringVal: "alice"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "secret", Action: ActionDrop},
	}}

	out, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out[0].Columns) != 2 {
		t.Fatalf("len(out cols) = %d, want 2", len(out[0].Columns))
	}
	for _, c := range out[0].Columns {
		if c.Name == "secret" {
			t.Errorf("dropped column still present: %+v", c)
		}
	}
	if !reflect.DeepEqual(stats.ColumnsRedacted, []string{"secret"}) {
		t.Errorf("ColumnsRedacted = %v, want [secret]", stats.ColumnsRedacted)
	}
}

func TestRedactor_ActionScrubText_PassesThroughUnchanged(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "body", Kind: KindString, Value: Value{StringVal: "ssn 123-45-6789 here"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "body", Action: ActionScrubText},
	}}

	out, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(out[0].Columns[0], in[0].Columns[0]) {
		t.Errorf("ActionScrubText column changed at the redactor stage: got=%#v want=%#v", out[0].Columns[0], in[0].Columns[0])
	}
	if !reflect.DeepEqual(stats.ColumnsRedacted, []string{"body"}) {
		t.Errorf("ColumnsRedacted = %v, want [body]", stats.ColumnsRedacted)
	}
}

func TestRedactor_ActionSummarise_CallsSandboxAndReplaces(t *testing.T) {
	t.Parallel()

	sum := &recordingSummariser{out: []byte("SHORT")}
	r := NewColumnRedactor(newKeyring(t, "acme"), sum)
	in := []Row{{Columns: []Column{
		{Name: "bio", Kind: KindString, Value: Value{StringVal: "a long bio with secrets"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "bio", Action: ActionSummarise},
	}}

	out, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; got != "SHORT" {
		t.Errorf("summarised value = %q, want %q", got, "SHORT")
	}
	if out[0].Columns[0].Kind != KindString {
		t.Errorf("Kind = %v, want KindString", out[0].Columns[0].Kind)
	}
	sum.mu.Lock()
	defer sum.mu.Unlock()
	if sum.tenant != "acme" {
		t.Errorf("summariser saw tenant %q, want %q", sum.tenant, "acme")
	}
	if string(sum.payload) != "a long bio with secrets" {
		t.Errorf("summariser saw payload %q", string(sum.payload))
	}
	if !reflect.DeepEqual(stats.ColumnsRedacted, []string{"bio"}) {
		t.Errorf("ColumnsRedacted = %v, want [bio]", stats.ColumnsRedacted)
	}
}

func TestRedactor_ActionSummarise_NilSandbox_ReturnsTypedError(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "bio", Kind: KindString, Value: Value{StringVal: "x"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "bio", Action: ActionSummarise},
	}}

	_, _, err := r.Apply(context.Background(), in, meta)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "redaction_summariser_missing" {
		t.Errorf("Message = %q, want %q", ce.Message, "redaction_summariser_missing")
	}
}

func TestRedactor_ActionSummarise_SummariserError_ReturnsTypedError(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), failingSummariser{err: errors.New("boom")})
	in := []Row{{Columns: []Column{
		{Name: "bio", Kind: KindString, Value: Value{StringVal: "x"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "bio", Action: ActionSummarise},
	}}

	_, _, err := r.Apply(context.Background(), in, meta)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
	if ce.Message != "redaction_summarise_failed" {
		t.Errorf("Message = %q, want %q", ce.Message, "redaction_summarise_failed")
	}
}

func TestRedactor_UnknownAction_ReturnsTypedError(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "x", Kind: KindString, Value: Value{StringVal: "v"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "x", Action: RedactionAction(99)},
	}}

	_, _, err := r.Apply(context.Background(), in, meta)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "redaction_action_unknown" {
		t.Errorf("Message = %q, want %q", ce.Message, "redaction_action_unknown")
	}
}

func TestRedactor_DoesNotMutateInputRows(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), staticSummariser{out: []byte("S")})
	original := []Row{{Columns: []Column{
		{Name: "id", Kind: KindInt64, Value: Value{Int64Val: 1}},
		{Name: "email", Kind: KindString, Value: Value{StringVal: "alice@example.com"}},
		{Name: "blob", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2, 3}}},
		{Name: "bio", Kind: KindString, Value: Value{StringVal: "longtext"}},
		{Name: "drop_me", Kind: KindString, Value: Value{StringVal: "gone"}},
	}}}
	snapshot := []Row{original[0].Copy()}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "email", Action: ActionHash},
		{Column: "blob", Action: ActionNull},
		{Column: "bio", Action: ActionSummarise},
		{Column: "drop_me", Action: ActionDrop},
	}}

	if _, _, err := r.Apply(context.Background(), original, meta); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(original, snapshot) {
		t.Fatalf("redactor mutated input rows:\n got=%#v\nwant=%#v", original, snapshot)
	}
}

func TestRedactor_Stats_ColumnsRedacted_SortedUnique(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{
		{Columns: []Column{
			{Name: "email", Kind: KindString, Value: Value{StringVal: "a@b.com"}},
			{Name: "name", Kind: KindString, Value: Value{StringVal: "alice"}},
		}},
		{Columns: []Column{
			{Name: "email", Kind: KindString, Value: Value{StringVal: "c@d.com"}},
			{Name: "name", Kind: KindString, Value: Value{StringVal: "bob"}},
		}},
	}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "name", Action: ActionMask, MaskPattern: MaskPatternGeneric},
		{Column: "email", Action: ActionHash},
	}}

	_, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := []string{"email", "name"}
	if !reflect.DeepEqual(stats.ColumnsRedacted, want) {
		t.Errorf("ColumnsRedacted = %v, want %v", stats.ColumnsRedacted, want)
	}
	if !sort.StringsAreSorted(stats.ColumnsRedacted) {
		t.Errorf("ColumnsRedacted not sorted: %v", stats.ColumnsRedacted)
	}
}

func TestRedactor_PassThroughColumn_UnchangedShape(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "id", Kind: KindInt64, Value: Value{Int64Val: 7}},
		{Name: "email", Kind: KindString, Value: Value{StringVal: "a@b.com"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "email", Action: ActionHash},
	}}

	out, _, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if !reflect.DeepEqual(out[0].Columns[0], in[0].Columns[0]) {
		t.Errorf("untouched column changed: got=%#v want=%#v", out[0].Columns[0], in[0].Columns[0])
	}
}

func TestRedactor_ConcurrentApply_NoRace(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), staticSummariser{out: []byte("S")})
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "email", Action: ActionHash},
		{Column: "bio", Action: ActionSummarise},
	}}

	const goroutines = 16
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				in := []Row{{Columns: []Column{
					{Name: "email", Kind: KindString, Value: Value{StringVal: "a@b.com"}},
					{Name: "bio", Kind: KindString, Value: Value{StringVal: "hello"}},
				}}}
				if _, _, err := r.Apply(context.Background(), in, meta); err != nil {
					t.Errorf("Apply: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestRedactor_ContextCancel_BeforeApply_ReturnsContextErr(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	in := []Row{{Columns: []Column{
		{Name: "x", Kind: KindString, Value: Value{StringVal: "v"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "x", Action: ActionHash},
	}}

	_, _, err := r.Apply(ctx, in, meta)
	if err == nil {
		t.Fatal("expected context error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestRedactor_BytesProcessed_AccountsForColumns(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{
		{Columns: []Column{
			{Name: "s", Kind: KindString, Value: Value{StringVal: "abcd"}},
			{Name: "b", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2}}},
			{Name: "i", Kind: KindInt64, Value: Value{Int64Val: 9}},
		}},
		{Columns: []Column{
			{Name: "s", Kind: KindString, Value: Value{StringVal: "xyz"}},
		}},
	}
	meta := PolicyMeta{Tenant: "acme"}

	_, stats, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := int64(4 + 2 + 8 + 3)
	if stats.BytesProcessed != want {
		t.Errorf("BytesProcessed = %d, want %d", stats.BytesProcessed, want)
	}
	if stats.RowsDropped != 0 {
		t.Errorf("RowsDropped = %d, want 0", stats.RowsDropped)
	}
}

func TestRedactor_ActionHash_KeyringMissingTenant_PropagatesTypedError(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(NewMemoryKeyring(nil), nil)
	in := []Row{{Columns: []Column{
		{Name: "x", Kind: KindString, Value: Value{StringVal: "v"}},
	}}}
	meta := PolicyMeta{Tenant: "ghost", Rules: []RedactionRule{
		{Column: "x", Action: ActionHash},
	}}

	_, _, err := r.Apply(context.Background(), in, meta)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INTERNAL_ERROR {
		t.Errorf("Code = %v, want INTERNAL_ERROR", ce.Code)
	}
}

func TestRedactor_ActionHash_OnBytesColumn(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{
		{Columns: []Column{{Name: "blob", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2, 3}}}}},
		{Columns: []Column{{Name: "blob", Kind: KindBytes, Value: Value{BytesVal: []byte{1, 2, 3}}}}},
		{Columns: []Column{{Name: "blob", Kind: KindBytes, Value: Value{BytesVal: []byte{9, 8, 7}}}}},
	}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "blob", Action: ActionHash},
	}}

	out, _, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if out[0].Columns[0].Value.StringVal != out[1].Columns[0].Value.StringVal {
		t.Errorf("same bytes hashed to different values")
	}
	if out[0].Columns[0].Value.StringVal == out[2].Columns[0].Value.StringVal {
		t.Errorf("different bytes hashed to same value")
	}
}

func TestRedactor_ActionMask_BytesColumn_RendersFromBytes(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "cc", Kind: KindBytes, Value: Value{BytesVal: []byte("4111111111111234")}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "cc", Action: ActionMask, MaskPattern: MaskPatternCreditCard},
	}}
	out, _, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; got != "****-****-****-1234" {
		t.Errorf("masked bytes column = %q", got)
	}
}

func TestRedactor_ActionMask_OnNonStringNonBytes_FallsThroughGeneric(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "age", Kind: KindInt64, Value: Value{Int64Val: 42}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: "age", Action: ActionMask, MaskPattern: MaskPatternSSN},
	}}
	out, _, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if got := out[0].Columns[0].Value.StringVal; got != "***" {
		t.Errorf("non-string mask = %q, want %q", got, "***")
	}
}

func TestRedactor_BytesProcessed_IgnoresNullColumn(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: "n", Kind: KindNull, Value: Value{IsNull: true}},
		{Name: "ks", Kind: KindString, Value: Value{IsNull: true, StringVal: "ignored"}},
		{Name: "kn", Kind: KindNull, Value: Value{}},
		{Name: "live", Kind: KindString, Value: Value{StringVal: "hello"}},
	}}}
	_, stats, err := r.Apply(context.Background(), in, PolicyMeta{Tenant: "acme"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if stats.BytesProcessed != int64(len("hello")) {
		t.Errorf("BytesProcessed = %d, want %d", stats.BytesProcessed, len("hello"))
	}
}

func TestRedactor_EmptyInput_NoError(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	out, stats, err := r.Apply(context.Background(), nil, PolicyMeta{Tenant: "acme"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(out) != 0 {
		t.Errorf("len(out) = %d, want 0", len(out))
	}
	if stats.ColumnsRedacted != nil {
		t.Errorf("ColumnsRedacted = %v, want nil", stats.ColumnsRedacted)
	}
	if stats.BytesProcessed != 0 {
		t.Errorf("BytesProcessed = %d, want 0", stats.BytesProcessed)
	}
}

func TestRedactor_ActionHash_NumericColumns_ProduceDistinctHashes(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	hashOf := func(name string, kind ColumnKind, v Value) string {
		t.Helper()
		in := []Row{{Columns: []Column{{Name: name, Kind: kind, Value: v}}}}
		meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
			{Column: name, Action: ActionHash},
		}}
		out, _, err := r.Apply(context.Background(), in, meta)
		if err != nil {
			t.Fatalf("Apply(%s): %v", name, err)
		}
		return out[0].Columns[0].Value.StringVal
	}

	id1 := hashOf("user_id", KindInt64, Value{Int64Val: 1})
	id2 := hashOf("user_id", KindInt64, Value{Int64Val: 2})
	if id1 == id2 {
		t.Errorf("int64(1) and int64(2) collided: both hashed to %q", id1)
	}

	intZero := hashOf("c", KindInt64, Value{Int64Val: 0})
	boolFalse := hashOf("c", KindBool, Value{BoolVal: false})
	timeZero := hashOf("c", KindTime, Value{TimeVal: time.Unix(0, 0).UTC()})
	floatZero := hashOf("c", KindFloat64, Value{Float64Val: 0})
	stringEmpty := hashOf("c", KindString, Value{StringVal: ""})

	combos := map[string]string{
		"int64(0)":     intZero,
		"bool(false)":  boolFalse,
		"time.Unix(0)": timeZero,
		"float64(0)":   floatZero,
		"string(\"\")": stringEmpty,
	}
	seen := make(map[string]string)
	for label, h := range combos {
		if prev, dup := seen[h]; dup {
			t.Errorf("%s collided with %s (both hashed to %q)", label, prev, h)
		}
		seen[h] = label
	}

	a := hashOf("amt", KindFloat64, Value{Float64Val: 1.5})
	b := hashOf("amt", KindFloat64, Value{Float64Val: 1.50000001})
	if a == b {
		t.Errorf("float64(1.5) and float64(1.50000001) collided: %q", a)
	}
}

func TestRedactor_BuildRuleIndex_NormalizesAndRejectsDuplicates(t *testing.T) {
	t.Parallel()

	rules := []RedactionRule{
		{Column: "email", Action: ActionHash},
		{Column: "Email", Action: ActionNull},
	}
	_, err := buildRuleIndex(rules)
	if err == nil {
		t.Fatal("expected INVALID_QUERY for duplicate normalized column name, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T", err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != "redaction_rule_duplicate_column" {
		t.Errorf("Message = %q, want %q", ce.Message, "redaction_rule_duplicate_column")
	}
}

func TestRedactor_Apply_CaseVariantColumnName_StillRedacted(t *testing.T) {
	t.Parallel()

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	for _, adapterName := range []string{"email", "Email", "EMAIL", "eMaIl"} {
		in := []Row{{Columns: []Column{
			{Name: adapterName, Kind: KindString, Value: Value{StringVal: "alice@example.com"}},
		}}}
		meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
			{Column: "email", Action: ActionHash},
		}}
		out, _, err := r.Apply(context.Background(), in, meta)
		if err != nil {
			t.Fatalf("Apply(%q): %v", adapterName, err)
		}
		got := out[0].Columns[0].Value.StringVal
		if got == "alice@example.com" {
			t.Errorf("adapter column %q bypassed redaction: raw value survived", adapterName)
		}
		if len(got) != 64 {
			t.Errorf("adapter column %q: hashed length = %d, want 64 hex chars", adapterName, len(got))
		}
	}
}

func TestRedactor_Apply_NFDColumnName_StillRedacted(t *testing.T) {
	t.Parallel()

	nfcName := "café_email"
	nfdName := "café_email"

	r := NewColumnRedactor(newKeyring(t, "acme"), nil)
	in := []Row{{Columns: []Column{
		{Name: nfdName, Kind: KindString, Value: Value{StringVal: "alice@example.com"}},
	}}}
	meta := PolicyMeta{Tenant: "acme", Rules: []RedactionRule{
		{Column: nfcName, Action: ActionHash},
	}}
	out, _, err := r.Apply(context.Background(), in, meta)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	got := out[0].Columns[0].Value.StringVal
	if got == "alice@example.com" {
		t.Errorf("NFD adapter column bypassed NFC rule: raw value survived")
	}
}

func TestRedactor_MaskSSN_MultibyteSuffix_NoCorruption(t *testing.T) {
	t.Parallel()

	in := "12-3-ö"
	got := maskSSN(in)
	if got != "***-**--3-ö" {
		t.Errorf("maskSSN(%q) = %q, want %q", in, got, "***-**--3-ö")
	}
	if !utf8ValidString(got) {
		t.Errorf("maskSSN output is not valid UTF-8: %q", got)
	}

	cc := maskCreditCard(in)
	if cc != "****-****-****--3-ö" {
		t.Errorf("maskCreditCard(%q) = %q, want %q", in, cc, "****-****-****--3-ö")
	}
}

func utf8ValidString(s string) bool {
	for _, r := range s {
		if r == '�' && len(s) > 0 {
			return false
		}
	}
	return true
}
