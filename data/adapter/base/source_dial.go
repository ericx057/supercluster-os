package base

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
)

// On a hosted deployment private ranges reach the provider, not the customer, so
// this defaults off. Metadata and link-local targets are refused either way.
const AllowPrivateSourcesEnv = "DATA_ALLOW_PRIVATE_SOURCES"

// Only "true" enables it, so a typo keeps the safe default.
func AllowPrivateSources(getenv func(string) string) bool {
	return strings.EqualFold(strings.TrimSpace(getenv(AllowPrivateSourcesEnv)), "true")
}

// Private ranges sources may reach while AllowPrivateSourcesEnv is off.
const PrivateSourceCIDRsEnv = "DATA_PRIVATE_SOURCE_CIDRS"

// Caps entry breadth so one line cannot admit a whole VPC.
const (
	minPrivateSourceBitsV4 = 24
	minPrivateSourceBitsV6 = 64
)

// Any invalid entry is an error, so a bad setting stops boot instead of widening.
func PrivateSourceCIDRs(getenv func(string) string) ([]*net.IPNet, error) {
	var out []*net.IPNet
	for _, raw := range strings.Split(getenv(PrivateSourceCIDRsEnv), ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		ip, n, err := net.ParseCIDR(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %q: %w", PrivateSourceCIDRsEnv, raw, err)
		}
		ones, bits := n.Mask.Size()
		min := minPrivateSourceBitsV6
		if bits == 32 {
			min = minPrivateSourceBitsV4
		} else if ip.To4() != nil || n.IP.To4() != nil {
			min = 96 + minPrivateSourceBitsV4
		}
		if !ip.IsPrivate() || !n.IP.IsPrivate() || ones < min {
			return nil, fmt.Errorf("%s: %q must be a private range of /%d or narrower", PrivateSourceCIDRsEnv, raw, min)
		}
		out = append(out, n)
	}
	return out, nil
}

func NewSourceAllowList(allowPrivate bool, privateCIDRs []*net.IPNet) AllowList {
	al, _ := NewAllowListWith(nil, allowPrivate) // no entries, so it cannot fail
	a := al.(*allowList)
	a.privateCIDRs = privateCIDRs
	return a
}

// Checks each resolved address at connect time, which closes DNS rebinding.
func SourceDialFunc(allowPrivate bool, privateCIDRs ...*net.IPNet) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return NewGuardedDialer(NewSourceAllowList(allowPrivate, privateCIDRs)).DialContext
}

func IsDialGuardRefusal(err error) bool {
	var ae *net.AddrError
	return errors.As(err, &ae) && ae.Err == dialGuardRefusal
}
