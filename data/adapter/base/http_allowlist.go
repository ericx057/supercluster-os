package base

import (
	"net"
	"strings"
)

// AllowList is the SSRF gate for every HTTP-family URL, including redirect
// and OAuth token targets. Metadata hosts are denied even when listed.
type AllowList interface {
	Allows(host string) (bool, string)
	// AllowsIP checks the resolved dial target, which closes DNS rebinding.
	AllowsIP(ip net.IP) bool
}

var DenyMetadataHosts = []string{
	"169.254.169.254",          // AWS / DO / Azure IMDS
	"100.100.100.200",          // Alibaba Cloud
	"metadata.google.internal", // GCP
	"metadata",                 // legacy GCP short name
}

type allowList struct {
	exact          map[string]struct{}
	wildcards      []string
	denyHostsM     map[string]struct{}
	permitLoopback bool
	// privateCIDRs admits private (never loopback) IPs inside these ranges.
	privateCIDRs []*net.IPNet
}

func NewAllowList(entries []string) (AllowList, error) {
	return NewAllowListWith(entries, false)
}

// permitLoopback admits loopback and RFC 1918 targets; production must not set it.
func NewAllowListWith(entries []string, permitLoopback bool) (AllowList, error) {
	a := &allowList{
		exact:          make(map[string]struct{}, len(entries)),
		denyHostsM:     make(map[string]struct{}, len(DenyMetadataHosts)),
		permitLoopback: permitLoopback,
	}
	for _, h := range DenyMetadataHosts {
		a.denyHostsM[h] = struct{}{}
	}
	for _, raw := range entries {
		h := normaliseHost(raw)
		if h == "" {
			continue
		}
		if strings.HasPrefix(h, "*.") {
			a.wildcards = append(a.wildcards, h[1:])
			continue
		}
		a.exact[h] = struct{}{}
	}
	return a, nil
}

func (a *allowList) Allows(host string) (bool, string) {
	h := normaliseHost(host)
	if h == "" {
		return false, h
	}
	if _, deny := a.denyHostsM[h]; deny {
		return false, h
	}
	if ip := net.ParseIP(h); ip != nil {
		if isDeniedIP(ip) {
			if a.permitLoopback && (ip.IsLoopback() || ip.IsPrivate()) {
				// dev/test opt-in; fall through to the literal match
			} else {
				return false, h
			}
		}
	}
	if _, ok := a.exact[h]; ok {
		return true, h
	}
	for _, suf := range a.wildcards {
		if strings.HasSuffix(h, suf) {
			prefix := strings.TrimSuffix(h, suf)
			if prefix != "" && !strings.Contains(prefix, ".") {
				return true, h
			}
		}
	}
	return false, h
}

// Returns "" for userinfo input so user@host cannot bypass the allow-list.
func normaliseHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	if h == "" {
		return ""
	}
	if strings.Contains(h, "@") {
		return ""
	}
	if strings.HasPrefix(h, "[") {
		if end := strings.Index(h, "]"); end > 0 {
			h = h[1:end]
		}
	} else if i := strings.LastIndex(h, ":"); i > 0 && !strings.Contains(h[:i], ":") {
		h = h[:i]
	}
	return strings.TrimSuffix(h, ".")
}

// Alibaba metadata sits in CGNAT space, outside the ranges isDeniedIP covers.
var denyMetadataIPs = []net.IP{net.ParseIP("100.100.100.200")}

func (a *allowList) AllowsIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	for _, d := range denyMetadataIPs {
		if ip.Equal(d) {
			return false
		}
	}
	if isDeniedIP(ip) {
		if a.permitLoopback && (ip.IsLoopback() || ip.IsPrivate()) {
			return true
		}
		if ip.IsPrivate() {
			for _, n := range a.privateCIDRs {
				if n.Contains(ip) {
					return true
				}
			}
		}
		return false
	}
	return true
}

func isDeniedIP(ip net.IP) bool {
	if ip.IsLoopback() || ip.IsUnspecified() || ip.IsMulticast() {
		return true
	}
	if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return true
	}
	if ip.IsPrivate() {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		if v4[0] == 0 {
			return true
		}
		if v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
			return true
		}
		if v4[0] == 255 && v4[1] == 255 && v4[2] == 255 && v4[3] == 255 {
			return true
		}
	}
	return false
}
