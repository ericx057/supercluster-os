package oauthbroker

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

type PgExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) error
	QueryRowContext(ctx context.Context, query string, args ...any) RowScanner
}

type RowScanner interface {
	Scan(dest ...any) error
}

// Access and Refresh are stored as AES-256-GCM ciphertext; oauth_tokens is created by migration.
type postgresStore struct {
	db      PgExecutor
	kek     []byte
	keyring *tokenKeyring
}

func NewPostgresStore(db PgExecutor, kek []byte) TokenStore {
	return &postgresStore{db: db, kek: append([]byte(nil), kek...)}
}

func NewPostgresStoreKeyring(db PgExecutor, active string, keys map[string][]byte, legacy string) (TokenStore, error) {
	if db == nil {
		return nil, errors.New("oauthbroker: database required")
	}
	ring, err := newTokenKeyring(active, keys, legacy)
	if err != nil {
		return nil, err
	}
	return &postgresStore{db: db, keyring: ring}, nil
}

func (s *postgresStore) seal(pt []byte) ([]byte, error) {
	if s.keyring != nil {
		return s.keyring.seal(pt)
	}
	return seal(s.kek, pt)
}

func (s *postgresStore) open(ct []byte) ([]byte, error) {
	if s.keyring != nil {
		return s.keyring.open(ct)
	}
	return open(s.kek, ct)
}

const upsertTokenSQL = `INSERT INTO oauth_tokens` +
	` (tenant, provider, principal, access_ct, refresh_ct, expiry, scopes)` +
	` VALUES ($1,$2,$3,$4,$5,$6,$7)` +
	` ON CONFLICT (tenant, provider, principal) DO UPDATE SET` +
	` access_ct=EXCLUDED.access_ct, refresh_ct=EXCLUDED.refresh_ct,` +
	` expiry=EXCLUDED.expiry, scopes=EXCLUDED.scopes`

const selectTokenSQL = `SELECT access_ct, refresh_ct, expiry, scopes` +
	` FROM oauth_tokens WHERE tenant=$1 AND provider=$2 AND principal=$3`

const deleteTokenSQL = `DELETE FROM oauth_tokens` +
	` WHERE tenant=$1 AND provider=$2 AND principal=$3`

func (s *postgresStore) Put(ctx context.Context, k Key, t Token) error {
	accessCT, err := s.seal([]byte(t.Access))
	if err != nil {
		return err
	}
	refreshCT, err := s.seal([]byte(t.Refresh))
	if err != nil {
		return err
	}
	// Scopes never contain spaces (RFC 6749 §3.3), so a space join is lossless.
	return s.db.ExecContext(ctx, upsertTokenSQL,
		k.Tenant, k.Provider, k.Principal,
		accessCT, refreshCT, t.Expiry.UTC(), strings.Join(t.Scopes, " "))
}

func (s *postgresStore) Get(ctx context.Context, k Key) (Token, bool, error) {
	var (
		accessCT, refreshCT []byte
		expiry              time.Time
		scopes              string
	)
	err := s.db.QueryRowContext(ctx, selectTokenSQL, k.Tenant, k.Provider, k.Principal).
		Scan(&accessCT, &refreshCT, &expiry, &scopes)
	if errors.Is(err, sql.ErrNoRows) {
		return Token{}, false, nil
	}
	if err != nil {
		return Token{}, false, err
	}
	access, err := s.open(accessCT)
	if err != nil {
		return Token{}, false, err
	}
	refresh, err := s.open(refreshCT)
	if err != nil {
		return Token{}, false, err
	}
	return Token{
		Access:  string(access),
		Refresh: string(refresh),
		Expiry:  expiry.UTC(),
		Scopes:  strings.Fields(scopes),
	}, true, nil
}

func (s *postgresStore) Delete(ctx context.Context, k Key) error {
	return s.db.ExecContext(ctx, deleteTokenSQL, k.Tenant, k.Provider, k.Principal)
}
