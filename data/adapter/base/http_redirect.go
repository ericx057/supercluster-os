package base

import (
	"net/url"
	"strings"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type RedirectEventSink func(event string)

type RedirectPolicy interface {
	// OnRedirect re-checks the AllowList at every hop and always rejects an HTTPS to HTTP downgrade.
	OnRedirect(from, to *url.URL, hop int, sink RedirectEventSink) *core.Error
	MaxHops() int
	// RewriteHeaders strips Authorization on cross-origin hops and returns a new map.
	RewriteHeaders(from, to *url.URL, in map[string]string) map[string]string
}

type redirectPolicy struct {
	enabled       bool
	redirectHosts map[string]struct{}
	maxHops       int
	allowList     AllowList
}

func NewRedirectPolicy(enabled bool, redirectHosts []string, maxHops int, al AllowList) RedirectPolicy {
	rh := make(map[string]struct{}, len(redirectHosts))
	for _, h := range redirectHosts {
		rh[normaliseHost(h)] = struct{}{}
	}
	p := &redirectPolicy{
		enabled:       enabled,
		redirectHosts: rh,
		maxHops:       maxHops,
		allowList:     al,
	}
	if !enabled {
		p.maxHops = 0
	}
	return p
}

func (p *redirectPolicy) MaxHops() int { return p.maxHops }

func (p *redirectPolicy) OnRedirect(from, to *url.URL, hop int, sink RedirectEventSink) *core.Error {
	if !p.enabled {
		emit(sink, "http_redirect_disabled")
		return core.New(core.INVALID_QUERY, "http_redirect_disabled")
	}
	if hop > p.maxHops {
		emit(sink, "http_redirect_max_hops")
		return core.New(core.INVALID_QUERY, "http_redirect_max_hops")
	}
	fromScheme := strings.ToLower(from.Scheme)
	toScheme := strings.ToLower(to.Scheme)
	if toScheme != "http" && toScheme != "https" {
		emit(sink, "http_redirect_scheme_not_allowed")
		return core.New(core.INVALID_QUERY, "http_redirect_scheme_not_allowed")
	}
	if fromScheme == "https" && toScheme == "http" {
		emit(sink, "http_redirect_downgrade")
		return core.New(core.INVALID_QUERY, "http_redirect_downgrade")
	}
	toHost := normaliseHost(to.Hostname())
	if _, listed := p.redirectHosts[toHost]; !listed {
		emit(sink, "http_redirect_host_not_allowed")
		return core.New(core.INVALID_QUERY, "http_redirect_host_not_allowed")
	}
	if p.allowList == nil {
		emit(sink, "http_redirect_host_denied_by_allowlist")
		return core.New(core.INVALID_QUERY, "http_redirect_host_denied_by_allowlist")
	}
	if ok, _ := p.allowList.Allows(toHost); !ok {
		emit(sink, "http_redirect_host_denied_by_allowlist")
		return core.New(core.INVALID_QUERY, "http_redirect_host_denied_by_allowlist")
	}
	emit(sink, "http_redirect_allowed")
	return nil
}

func (p *redirectPolicy) RewriteHeaders(from, to *url.URL, in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	crossOrigin := !sameOrigin(from, to)
	for k, v := range in {
		if crossOrigin && eqAuthorization(k) {
			continue
		}
		out[k] = v
	}
	return out
}

func sameOrigin(a, b *url.URL) bool {
	sa, sb := strings.ToLower(a.Scheme), strings.ToLower(b.Scheme)
	return sa == sb && normaliseHost(a.Hostname()) == normaliseHost(b.Hostname()) && effectivePort(sa, a.Port()) == effectivePort(sb, b.Port())
}

func effectivePort(scheme, port string) string {
	if port != "" {
		return port
	}
	switch scheme {
	case "https":
		return "443"
	case "http":
		return "80"
	}
	return ""
}

func eqAuthorization(k string) bool {
	const want = "Authorization"
	if len(k) != len(want) {
		return false
	}
	for i := 0; i < len(k); i++ {
		a, b := k[i], want[i]
		if a >= 'A' && a <= 'Z' {
			a += 'a' - 'A'
		}
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if a != b {
			return false
		}
	}
	return true
}

func emit(sink RedirectEventSink, ev string) {
	if sink != nil {
		sink(ev)
	}
}
