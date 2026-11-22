package parcel

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func testKey() []byte {
	k := make([]byte, keySize)
	for i := range k {
		k[i] = byte(i + 1)
	}
	return k
}

func mustSealer(t *testing.T, key []byte) *Sealer {
	t.Helper()
	s, err := NewSealer(key)
	if err != nil {
		t.Fatalf("NewSealer: %v", err)
	}
	return s
}

func assertSignatureRejected(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("error is not a *core.Error: %v (%T)", err, err)
	}
	if ce.Code != core.SIGNATURE_REJECTED {
		t.Fatalf("Code = %v, want SIGNATURE_REJECTED", ce.Code)
	}
}

func TestSealer_RoundTrip(t *testing.T) {
	s := mustSealer(t, testKey())
	p := baseParcel()

	wire, err := s.Seal(p)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	got, err := s.Open(wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	assertParcelsEqual(t, got, p)
}

func TestSealer_Confidentiality(t *testing.T) {
	markers := []string{
		"MARKER_SOURCE_9f3a",
		"MARKER_SCHEMA_9f3a",
		"MARKER_TABLE_9f3a",
		"MARKER_COLUMN_9f3a",
		"MARKER_PREDICATE_OPERAND_9f3a",
	}

	p := baseParcel()
	p.Accesses = AccessSet{{
		Source:  markers[0],
		Schema:  markers[1],
		Table:   markers[2],
		Columns: []string{markers[3]},
		Filter: core.FilterDoc{Root: core.FilterNode{
			Op:     core.FilterOpEq,
			Field:  "status",
			Values: []core.FilterValue{core.NewStringFilterValue(markers[4])},
		}},
	}}

	s := mustSealer(t, testKey())
	wire, err := s.Seal(p)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}

	raw, err := base64.RawURLEncoding.DecodeString(wire)
	if err != nil {
		t.Fatalf("base64 decode wire: %v", err)
	}

	for _, m := range markers {
		if bytes.Contains(raw, []byte(m)) {
			t.Fatalf("marker %q found in sealed wire bytes — parcel body leaked in plaintext", m)
		}
	}

	plaintext, err := p.Canonical()
	if err != nil {
		t.Fatalf("Canonical: %v", err)
	}
	for _, m := range markers {
		if !bytes.Contains(plaintext, []byte(m)) {
			t.Fatalf("test setup bug: marker %q does not even appear in the plaintext canonical bytes", m)
		}
	}
}

func TestSealer_TamperEachRegion(t *testing.T) {
	s := mustSealer(t, testKey())
	wire, err := s.Seal(baseParcel())
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(wire)
	if err != nil {
		t.Fatalf("base64 decode: %v", err)
	}
	const nonceLen = 12
	const tagLen = 16
	if len(raw) < 1+nonceLen+tagLen {
		t.Fatalf("sealed wire too short to tamper all regions: %d bytes", len(raw))
	}

	regions := map[string]int{
		"version":    0,
		"nonce":      1,
		"ciphertext": 1 + nonceLen,
		"tag":        len(raw) - 1,
	}

	for name, offset := range regions {
		t.Run(name, func(t *testing.T) {
			tampered := append([]byte(nil), raw...)
			tampered[offset] ^= 0xFF
			tamperedWire := base64.RawURLEncoding.EncodeToString(tampered)

			_, err := s.Open(tamperedWire)
			assertSignatureRejected(t, err)
		})
	}
}

func TestSealer_WrongKeyFails(t *testing.T) {
	s1 := mustSealer(t, testKey())
	otherKey := testKey()
	otherKey[0] ^= 0xFF
	s2 := mustSealer(t, otherKey)

	wire, err := s1.Seal(baseParcel())
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	_, err = s2.Open(wire)
	assertSignatureRejected(t, err)
}

func TestSealer_ShortKeyRejectedAtConstruction(t *testing.T) {
	tests := []struct {
		name string
		key  []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"31 bytes", make([]byte, 31)},
		{"33 bytes", make([]byte, 33)},
		{"16 bytes (AES-128 length)", make([]byte, 16)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := NewSealer(tt.key)
			if !errors.Is(err, ErrInvalidKeySize) || s != nil {
				t.Fatalf("NewSealer(%d bytes) = (%v, %v), want (nil, ErrInvalidKeySize)", len(tt.key), s, err)
			}
		})
	}
}

func TestSealer_TwoSealsDifferAndBothOpen(t *testing.T) {
	s := mustSealer(t, testKey())
	p := baseParcel()

	wire1, err := s.Seal(p)
	if err != nil {
		t.Fatalf("Seal 1: %v", err)
	}
	wire2, err := s.Seal(p)
	if err != nil {
		t.Fatalf("Seal 2: %v", err)
	}
	if wire1 == wire2 {
		t.Fatal("two Seal calls for the same Parcel produced identical wires — nonce reuse")
	}

	got1, err := s.Open(wire1)
	if err != nil {
		t.Fatalf("Open wire1: %v", err)
	}
	got2, err := s.Open(wire2)
	if err != nil {
		t.Fatalf("Open wire2: %v", err)
	}
	assertParcelsEqual(t, got1, p)
	assertParcelsEqual(t, got2, p)
}

func TestSeal_RoundTripsAJoinedParcel(t *testing.T) {
	s := mustSealer(t, testKey())
	p := linkedParcel()

	wire, err := s.Seal(p)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	got, err := s.Open(wire)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	want := p
	want.Accesses = p.Accesses.Normalize()
	assertParcelsEqual(t, got, want)
	if !reflect.DeepEqual(got.Links, p.Links) {
		t.Fatalf("Open round trip Links: got %+v, want %+v", got.Links, p.Links)
	}
}

func TestOpen_RefusesAV1Wire(t *testing.T) {
	s := mustSealer(t, testKey())

	access, err := Access{Source: "postgres-main"}.canonical()
	if err != nil {
		t.Fatalf("access canonical: %v", err)
	}
	var buf bytes.Buffer
	writeInt64(&buf, 1)
	writeLenString(&buf, "tenant-a")
	writeLenString(&buf, "bearer-a")
	writeLenString(&buf, "")
	writeLenString(&buf, "workflow-a")
	writeInt64(&buf, 1)
	writeLenBytes(&buf, access)
	writeInt64(&buf, 0)
	writeInt64(&buf, 0)
	writeTime(&buf, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	plaintext := buf.Bytes()
	if _, err := Decode(plaintext); err != nil {
		t.Fatalf("fixture is not a well-formed canonical body: %v", err)
	}

	gcm, err := s.gcm()
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	aad := []byte{0x01}
	out := make([]byte, 0, 1+len(nonce)+len(plaintext)+gcm.Overhead())
	out = append(out, 0x01)
	out = append(out, nonce...)
	out = gcm.Seal(out, nonce, plaintext, aad)
	wire := base64.RawURLEncoding.EncodeToString(out)

	_, err = s.Open(wire)
	assertSignatureRejected(t, err)
}

func TestSealer_UnknownVersionRejected(t *testing.T) {
	s := mustSealer(t, testKey())
	wire, err := s.Seal(baseParcel())
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(wire)
	if err != nil {
		t.Fatalf("base64 decode: %v", err)
	}

	raw[0] = wireVersion + 1
	tamperedWire := base64.RawURLEncoding.EncodeToString(raw)

	_, err = s.Open(tamperedWire)
	assertSignatureRejected(t, err)
}

func TestSealer_MalformedBase64Rejected(t *testing.T) {
	s := mustSealer(t, testKey())
	_, err := s.Open("not valid base64url !!!")
	assertSignatureRejected(t, err)
}

func TestSealer_TruncatedInputRejected(t *testing.T) {
	s := mustSealer(t, testKey())
	wire, err := s.Seal(baseParcel())
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(wire)
	if err != nil {
		t.Fatalf("base64 decode: %v", err)
	}

	truncated := base64.RawURLEncoding.EncodeToString(raw[:5])
	_, err = s.Open(truncated)
	assertSignatureRejected(t, err)
}

func TestSealer_SealRefusesInvalidParcel(t *testing.T) {
	s := mustSealer(t, testKey())
	p := baseParcel()
	p.Tenant = ""

	_, err := s.Seal(p)
	if !errors.Is(err, ErrEmptyTenant) {
		t.Fatalf("Seal(invalid parcel) error = %v, want ErrEmptyTenant", err)
	}
}

func encodeBypassingValidate(t *testing.T, p Parcel) []byte {
	t.Helper()
	var buf bytes.Buffer
	writeInt64(&buf, int64(p.V))
	writeLenString(&buf, p.Tenant)
	writeLenString(&buf, p.Bearer)
	writeLenString(&buf, p.Workflow)

	keys := make([][]byte, len(p.Accesses))
	for i, a := range p.Accesses {
		k, err := a.canonical()
		if err != nil {
			t.Fatalf("access canonical: %v", err)
		}
		keys[i] = k
	}
	writeInt64(&buf, int64(len(keys)))
	for _, k := range keys {
		writeLenBytes(&buf, k)
	}
	writeInt64(&buf, int64(p.Hop))
	writeTime(&buf, p.Exp)
	return buf.Bytes()
}

func TestSealer_OpenRevalidatesDecodedParcel(t *testing.T) {
	s := mustSealer(t, testKey())
	p := baseParcel()
	p.Tenant = ""
	if err := p.Validate(); !errors.Is(err, ErrEmptyTenant) {
		t.Fatalf("test setup bug: expected p to be invalid via ErrEmptyTenant, got %v", err)
	}

	plaintext := encodeBypassingValidate(t, p)

	gcm, err := s.gcm()
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	nonce := make([]byte, gcm.NonceSize())
	aad := []byte{wireVersion}
	out := make([]byte, 0, 1+len(nonce)+len(plaintext)+gcm.Overhead())
	out = append(out, wireVersion)
	out = append(out, nonce...)
	out = gcm.Seal(out, nonce, plaintext, aad)
	wire := base64.RawURLEncoding.EncodeToString(out)

	_, err = s.Open(wire)
	assertSignatureRejected(t, err)
}

func TestSealer_StringDoesNotLeakKey(t *testing.T) {
	key := testKey()
	s := mustSealer(t, key)

	for _, subject := range []struct {
		name string
		val  any
	}{
		{"pointer", s},
		{"value", *s},
	} {
		for _, format := range []string{"%v", "%+v", "%s"} {
			out := fmt.Sprintf(format, subject.val)
			if bytes.Contains([]byte(out), key) {
				t.Fatalf("fmt.Sprintf(%q, %s sealer) leaked the raw key: %q", format, subject.name, out)
			}
			if out != "parcel.Sealer" {
				t.Fatalf("fmt.Sprintf(%q, %s sealer) = %q, want %q", format, subject.name, out, "parcel.Sealer")
			}
		}
	}
}

func TestSealer_KeyID(t *testing.T) {
	k1 := testKey()
	k2 := append([]byte(nil), k1...)
	k2[0] ^= 0xFF

	a, b := mustSealer(t, k1).KeyID(), mustSealer(t, k2).KeyID()
	if a == b {
		t.Fatal("two different seal keys must have different fingerprints — telling replicas apart is the whole point")
	}
	if a != mustSealer(t, k1).KeyID() {
		t.Fatal("the fingerprint must be stable for one key")
	}
	if len(a) != 16 {
		t.Fatalf("fingerprint = %q (len %d), want 16 hex chars (8 derived bytes)", a, len(a))
	}
	if strings.Contains(hex.EncodeToString(k1), a) {
		t.Fatalf("fingerprint must be DERIVED, never a slice of the key itself: %s", a)
	}
}
