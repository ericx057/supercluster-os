package oauthbroker

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"
)

type fakePG struct {
	rows    map[Key]pgRow
	scanErr error
}
type pgRow struct {
	accessCT, refreshCT []byte
	expiry              time.Time
	scopes              string
}

func newFakePG() *fakePG { return &fakePG{rows: map[Key]pgRow{}} }

func (f *fakePG) ExecContext(_ context.Context, query string, args ...any) error {
	k := Key{args[0].(string), args[1].(string), args[2].(string)}
	switch {
	case strings.HasPrefix(query, "INSERT"):
		f.rows[k] = pgRow{args[3].([]byte), args[4].([]byte), args[5].(time.Time), args[6].(string)}
	case strings.HasPrefix(query, "DELETE"):
		delete(f.rows, k)
	}
	return nil
}

func (f *fakePG) QueryRowContext(_ context.Context, _ string, args ...any) RowScanner {
	k := Key{args[0].(string), args[1].(string), args[2].(string)}
	r, ok := f.rows[k]
	return &fakeRow{r: r, ok: ok, forceErr: f.scanErr}
}

type fakeRow struct {
	r        pgRow
	ok       bool
	forceErr error
}

func (fr *fakeRow) Scan(dest ...any) error {
	if fr.forceErr != nil {
		return fr.forceErr
	}
	if !fr.ok {
		return sql.ErrNoRows
	}
	*dest[0].(*[]byte) = fr.r.accessCT
	*dest[1].(*[]byte) = fr.r.refreshCT
	*dest[2].(*time.Time) = fr.r.expiry
	*dest[3].(*string) = fr.r.scopes
	return nil
}

func TestPostgresStoreReadsLegacyTokensAfterKeyRotation(t *testing.T) {
	db := newFakePG()
	ctx := context.Background()
	old := bytes.Repeat([]byte{1}, 32)
	keys := map[string][]byte{"old": old, "new": bytes.Repeat([]byte{2}, 32)}
	legacy := NewPostgresStore(db, old)
	k := Key{Tenant: "tenant", Provider: "provider", Principal: "principal"}
	want := Token{Access: "access", Refresh: "refresh"}
	if err := legacy.Put(ctx, k, want); err != nil {
		t.Fatal(err)
	}
	rotated, err := NewPostgresStoreKeyring(db, "new", keys, "old")
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := rotated.Get(ctx, k)
	if err != nil || !ok || got.Access != want.Access || got.Refresh != want.Refresh {
		t.Fatal("legacy token lost", err)
	}
	if err := rotated.Put(ctx, k, got); err != nil {
		t.Fatal(err)
	}
	if string(db.rows[k].accessCT[6:9]) != "new" || string(db.rows[k].refreshCT[6:9]) != "new" {
		t.Fatal("not using active key")
	}
	reader, err := NewPostgresStoreKeyring(db, "old", keys, "old")
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err = reader.Get(ctx, k)
	if err != nil || !ok || got.Access != want.Access || got.Refresh != want.Refresh {
		t.Fatal("rotated token lost", err)
	}
	missing, err := NewPostgresStoreKeyring(db, "old", map[string][]byte{"old": old}, "old")
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := missing.Get(ctx, k); err == nil || ok || got.Access != "" || got.Refresh != "" {
		t.Fatal("missing key did not fail closed")
	}
	if _, err := NewPostgresStoreKeyring(nil, "new", keys, "old"); err == nil {
		t.Fatal("accepted nil database")
	}
}

func TestPostgresStore_RoundTripEncryptedAtRest(t *testing.T) {
	db := newFakePG()
	kek := bytes.Repeat([]byte{0x7e}, 32)
	s := NewPostgresStore(db, kek)
	ctx := context.Background()
	k := Key{Tenant: "t1", Provider: "google", Principal: "u1"}
	want := Token{Access: "plain-access", Refresh: "plain-refresh", Expiry: time.Unix(200, 0).UTC(), Scopes: []string{"calendar.read", "email"}}

	if err := s.Put(ctx, k, want); err != nil {
		t.Fatal(err)
	}
	stored := db.rows[k]
	if bytes.Contains(stored.accessCT, []byte("plain-access")) {
		t.Fatal("access stored in plaintext")
	}
	if bytes.Contains(stored.refreshCT, []byte("plain-refresh")) {
		t.Fatal("refresh stored in plaintext")
	}

	got, ok, err := s.Get(ctx, k)
	if err != nil || !ok {
		t.Fatalf("Get ok=%v err=%v", ok, err)
	}
	if got.Access != want.Access || got.Refresh != want.Refresh || !got.Expiry.Equal(want.Expiry) {
		t.Fatalf("got %+v want %+v", got, want)
	}
	if strings.Join(got.Scopes, " ") != "calendar.read email" {
		t.Fatalf("scopes round-trip: %v", got.Scopes)
	}
}

func TestPostgresStore_MissIsNotAnError(t *testing.T) {
	s := NewPostgresStore(newFakePG(), bytes.Repeat([]byte{0x7e}, 32))
	_, ok, err := s.Get(context.Background(), Key{Tenant: "x"})
	if ok || err != nil {
		t.Fatalf("miss: ok=%v err=%v, want false,nil", ok, err)
	}
}

func TestPostgresStore_TamperFailsClosed(t *testing.T) {
	db := newFakePG()
	s := NewPostgresStore(db, bytes.Repeat([]byte{0x7e}, 32))
	ctx := context.Background()
	k := Key{Tenant: "t1", Provider: "zendesk", Principal: "u2"}
	if err := s.Put(ctx, k, Token{Access: "a", Refresh: "r"}); err != nil {
		t.Fatal(err)
	}
	db.rows[k].accessCT[0] ^= 0xff
	if _, _, err := s.Get(ctx, k); err == nil {
		t.Fatal("want fail-closed error on tampered ciphertext")
	}
}

func TestPostgresStore_BadKEKFailsWriteClosed(t *testing.T) {
	db := newFakePG()
	s := NewPostgresStore(db, bytes.Repeat([]byte{0x01}, 16))
	k := Key{Tenant: "t1", Provider: "google", Principal: "u1"}
	if err := s.Put(context.Background(), k, Token{Access: "a", Refresh: "r"}); err == nil {
		t.Fatal("want Put error with non-32-byte KEK")
	}
	if _, present := db.rows[k]; present {
		t.Fatal("nothing must be written when sealing fails")
	}
}

func TestPostgresStore_ScanErrorPropagates(t *testing.T) {
	db := newFakePG()
	db.scanErr = errors.New("connection reset")
	s := NewPostgresStore(db, bytes.Repeat([]byte{0x7e}, 32))
	_, ok, err := s.Get(context.Background(), Key{Tenant: "t1"})
	if ok || err == nil {
		t.Fatalf("want false,error on DB failure; got ok=%v err=%v", ok, err)
	}
}

func TestPostgresStore_RefreshTamperFailsClosed(t *testing.T) {
	db := newFakePG()
	s := NewPostgresStore(db, bytes.Repeat([]byte{0x7e}, 32))
	ctx := context.Background()
	k := Key{Tenant: "t1", Provider: "google", Principal: "u4"}
	if err := s.Put(ctx, k, Token{Access: "a", Refresh: "r"}); err != nil {
		t.Fatal(err)
	}
	db.rows[k].refreshCT[0] ^= 0xff
	if _, _, err := s.Get(ctx, k); err == nil {
		t.Fatal("want fail-closed error on tampered refresh ciphertext")
	}
}

func TestPostgresStore_Delete(t *testing.T) {
	db := newFakePG()
	s := NewPostgresStore(db, bytes.Repeat([]byte{0x7e}, 32))
	ctx := context.Background()
	k := Key{Tenant: "t1", Provider: "google", Principal: "u3"}
	_ = s.Put(ctx, k, Token{Access: "a"})
	if err := s.Delete(ctx, k); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Get(ctx, k); ok {
		t.Fatal("want miss after delete")
	}
}
