package base

import (
	"net"
	"testing"
)

func TestPrivateSourceCIDRsParse(t *testing.T) {
	env := func(v string) func(string) string {
		return func(k string) string {
			if k == PrivateSourceCIDRsEnv {
				return v
			}
			return ""
		}
	}
	got, err := PrivateSourceCIDRs(env(" 10.20.30.0/24, 10.20.31.7/32 ,fd00::/64"))
	if err != nil || len(got) != 3 {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := PrivateSourceCIDRs(env("")); err != nil || len(got) != 0 {
		t.Fatalf("empty: got %v, %v", got, err)
	}
	for _, bad := range []string{
		"10.0.0.0/16",
		"0.0.0.0/0",
		"8.8.8.0/24",
		"127.0.0.0/24",
		"169.254.169.0/24",
		"10.1.2.3",
		"fd00::/48",
	} {
		if _, err := PrivateSourceCIDRs(env(bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestSourceAllowListPrivateCIDRs(t *testing.T) {
	_, n, _ := net.ParseCIDR("10.20.30.0/24")
	al := NewSourceAllowList(false, []*net.IPNet{n})
	cases := map[string]bool{
		"10.20.30.5":      true,
		"10.20.31.5":      false,
		"192.168.1.1":     false,
		"127.0.0.1":       false,
		"169.254.169.254": false,
		"8.8.8.8":         true,
	}
	for ip, want := range cases {
		if got := al.AllowsIP(net.ParseIP(ip)); got != want {
			t.Errorf("AllowsIP(%s)=%v want %v", ip, got, want)
		}
	}
	if NewSourceAllowList(false, nil).AllowsIP(net.ParseIP("10.20.30.5")) {
		t.Error("private IP admitted with no CIDRs configured")
	}
}
