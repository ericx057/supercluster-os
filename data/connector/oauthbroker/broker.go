package oauthbroker

import (
	"context"
	"hash/fnv"
	"net/http"
	"sync"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const lockStripes = 256

const defaultClockSkew = 30 * time.Second

const defaultRefreshTimeout = 30 * time.Second

type TokenSource interface {
	AccessToken(ctx context.Context) (string, error)
}

type Broker struct {
	store     TokenStore
	providers map[string]ProviderConfig
	doer      HTTPDoer
	now       func() time.Time
	skew      time.Duration
	logf      func(format string, args ...any)

	locks [lockStripes]sync.Mutex
}

type Option func(*Broker)

func WithNow(now func() time.Time) Option { return func(b *Broker) { b.now = now } }

func WithHTTPDoer(d HTTPDoer) Option { return func(b *Broker) { b.doer = d } }

func WithLogger(logf func(format string, args ...any)) Option {
	return func(b *Broker) {
		if logf != nil {
			b.logf = logf
		}
	}
}

func NewBroker(store TokenStore, providers map[string]ProviderConfig, opts ...Option) *Broker {
	clonedProviders := make(map[string]ProviderConfig, len(providers))
	for k, v := range providers {
		clonedProviders[k] = v
	}
	b := &Broker{
		store:     store,
		providers: clonedProviders,
		doer:      &http.Client{Timeout: defaultRefreshTimeout},
		now:       func() time.Time { return time.Now().UTC() },
		skew:      defaultClockSkew,
		logf:      func(string, ...any) {},
	}
	for _, o := range opts {
		o(b)
	}
	return b
}

// AccessToken refreshes a missing or expired token once per key and never falls back to a stale token.
func (b *Broker) AccessToken(ctx context.Context, k Key) (string, error) {
	if tok, ok, err := b.store.Get(ctx, k); err != nil {
		return "", err
	} else if ok && !b.expired(tok) {
		return tok.Access, nil
	}

	lock := b.keyLock(k)
	lock.Lock()
	defer lock.Unlock()

	tok, ok, err := b.store.Get(ctx, k)
	if err != nil {
		return "", err
	}
	if ok && !b.expired(tok) {
		return tok.Access, nil
	}
	if !ok || tok.Refresh == "" {
		return "", core.New(core.PERMISSION_DENIED, "oauth: no refresh token for key")
	}
	prov, ok := b.providers[k.Provider]
	if !ok {
		return "", core.New(core.PERMISSION_DENIED, "oauth: unknown provider")
	}

	refreshed, err := refresh(ctx, b.doer, prov, tok.Refresh, b.now())
	if err != nil {
		b.logf("oauth refresh failed provider=%s tenant=%s principal=%s", k.Provider, k.Tenant, k.Principal)
		return "", err
	}
	if err := b.store.Put(ctx, k, refreshed); err != nil {
		return "", err
	}
	b.logf("oauth refresh ok provider=%s tenant=%s principal=%s", k.Provider, k.Tenant, k.Principal)
	return refreshed.Access, nil
}

func (b *Broker) For(k Key) TokenSource { return brokerTokenSource{b: b, k: k} }

type brokerTokenSource struct {
	b *Broker
	k Key
}

func (s brokerTokenSource) AccessToken(ctx context.Context) (string, error) {
	return s.b.AccessToken(ctx, s.k)
}

func (b *Broker) expired(tok Token) bool {
	return !b.now().Before(tok.Expiry.Add(-b.skew))
}

func (b *Broker) keyLock(k Key) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(k.Provider))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(k.Tenant))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(k.Principal))
	return &b.locks[h.Sum32()%lockStripes]
}
