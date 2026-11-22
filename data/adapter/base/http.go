package base

import (
	"context"
	"net/url"
	"strings"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const (
	defaultResponseCapBytes        = 10 << 20
	defaultResponseStreamThreshold = 1 << 20
)

type HttpOp struct {
	// Op is a lowercase verb: get, post, put, patch, delete, head, options.
	Op  string
	URL string
	// RedirectFromHost is set by the redirect handler on follow-up hops.
	RedirectFromHost string
}

var knownHttpOps = map[string]struct{}{
	"get": {}, "post": {}, "put": {}, "patch": {}, "delete": {}, "head": {}, "options": {},
}

type HttpOption func(*httpAdapterOpts)

type httpAdapterOpts struct {
	allowList   AllowList
	redirect    RedirectPolicy
	auth        *AuthRegistry
	tls         *TLSPolicy
	responseCap *ResponseCap
	rateLimit   *RateLimit
	retry       *RetryPolicy
}

func WithHttpAllowList(a AllowList) HttpOption {
	return func(o *httpAdapterOpts) { o.allowList = a }
}
func WithHttpRedirect(p RedirectPolicy) HttpOption {
	return func(o *httpAdapterOpts) { o.redirect = p }
}
func WithHttpAuth(r *AuthRegistry) HttpOption {
	return func(o *httpAdapterOpts) { o.auth = r }
}
func WithHttpTLS(p *TLSPolicy) HttpOption {
	return func(o *httpAdapterOpts) { o.tls = p }
}
func WithHttpResponseCap(c *ResponseCap) HttpOption {
	return func(o *httpAdapterOpts) { o.responseCap = c }
}
func WithHttpRateLimit(l *RateLimit) HttpOption {
	return func(o *httpAdapterOpts) { o.rateLimit = l }
}
func WithHttpRetry(p *RetryPolicy) HttpOption {
	return func(o *httpAdapterOpts) { o.retry = p }
}

// driverBox holds the HttpDriver as any so this package need not import net/http.
type driverBox struct{ any any }

// mu guards every policy so a concurrent Reconfigure cannot leave the SSRF AllowList torn mid-request.
type HttpAdapter struct {
	*BaseAdapter
	driver      *driverBox
	mu          sync.RWMutex
	allowList   AllowList
	redirect    RedirectPolicy
	auth        *AuthRegistry
	tls         *TLSPolicy
	responseCap *ResponseCap
	rateLimit   *RateLimit
	retry       *RetryPolicy
}

// NewHttpAdapter returns nil if b or driver is nil. Defaults: reject-all AllowList, no redirects,
// TLS 1.3, 10 MiB response cap (1 MiB stream threshold), no rate limit.
func NewHttpAdapter(b *BaseAdapter, driver any, opts ...HttpOption) *HttpAdapter {
	if b == nil || driver == nil {
		return nil
	}
	o := httpAdapterOpts{}
	for _, opt := range opts {
		opt(&o)
	}
	if o.allowList == nil {
		o.allowList, _ = NewAllowList(nil)
	}
	if o.redirect == nil {
		o.redirect = NewRedirectPolicy(false, nil, 0, o.allowList)
	}
	if o.auth == nil {
		o.auth = NewAuthRegistry()
	}
	if o.tls == nil {
		o.tls, _ = NewTLSPolicy(TLSPolicyOptions{})
	}
	if o.responseCap == nil {
		o.responseCap = NewResponseCap(defaultResponseCapBytes, defaultResponseStreamThreshold, nil)
	}
	if o.rateLimit == nil {
		o.rateLimit = NewRateLimit(0, 0, nil)
	}
	if o.retry == nil {
		o.retry = NewRetryPolicy(RetryOptions{})
	}
	return &HttpAdapter{
		BaseAdapter: b,
		driver:      &driverBox{any: driver},
		allowList:   o.allowList,
		redirect:    o.redirect,
		auth:        o.auth,
		tls:         o.tls,
		responseCap: o.responseCap,
		rateLimit:   o.rateLimit,
		retry:       o.retry,
	}
}

// Reconfigure swaps policies atomically; unsupplied options keep the existing policy.
func (h *HttpAdapter) Reconfigure(opts ...HttpOption) {
	h.mu.Lock()
	defer h.mu.Unlock()
	o := httpAdapterOpts{
		allowList:   h.allowList,
		redirect:    h.redirect,
		auth:        h.auth,
		tls:         h.tls,
		responseCap: h.responseCap,
		rateLimit:   h.rateLimit,
		retry:       h.retry,
	}
	for _, opt := range opts {
		opt(&o)
	}
	h.allowList = o.allowList
	h.redirect = o.redirect
	h.auth = o.auth
	h.tls = o.tls
	h.responseCap = o.responseCap
	h.rateLimit = o.rateLimit
	h.retry = o.retry
}

// Accessors return outside the lock so a slow AllowList lookup cannot stall Reconfigure.

func (h *HttpAdapter) Driver() any { return h.driver.any }

func (h *HttpAdapter) AllowList() AllowList {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.allowList
}

func (h *HttpAdapter) RedirectPolicy() RedirectPolicy {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.redirect
}

func (h *HttpAdapter) Auth() *AuthRegistry {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.auth
}

func (h *HttpAdapter) TLSPolicy() *TLSPolicy {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.tls
}

func (h *HttpAdapter) ResponseCap() *ResponseCap {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.responseCap
}

func (h *HttpAdapter) RateLimit() *RateLimit {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.rateLimit
}

func (h *HttpAdapter) RetryPolicy() *RetryPolicy {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.retry
}

func (h *HttpAdapter) Gate(_ context.Context, op HttpOp) *core.Error {
	o := strings.ToLower(op.Op)
	if _, ok := knownHttpOps[o]; !ok {
		return core.New(core.INVALID_QUERY, "http_gate_op_unknown")
	}
	if op.URL == "" {
		return core.New(core.INVALID_QUERY, "http_gate_url_empty")
	}
	u, err := url.Parse(op.URL)
	if err != nil || u.Host == "" {
		return core.New(core.INVALID_QUERY, "http_gate_url_parse")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return core.New(core.INVALID_QUERY, "http_gate_url_scheme_unsupported")
	}
	h.mu.RLock()
	al := h.allowList
	h.mu.RUnlock()
	if ok, _ := al.Allows(u.Hostname()); !ok {
		return core.New(core.INVALID_QUERY, "http_gate_host_not_allowed")
	}
	return nil
}
