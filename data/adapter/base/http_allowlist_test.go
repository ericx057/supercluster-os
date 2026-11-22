package base

import "testing"

func mustAllow(t *testing.T) AllowList {
	t.Helper()
	a, err := NewAllowList([]string{
		"api.example.test",
		"*.cdn.example.test",
		"8.8.8.8",
		"my.public.host",
	})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestAllowList_ExactHost_Matches(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("api.example.test"); !ok {
		t.Fatal("exact host should match")
	}
}

func TestAllowList_ExactHost_DifferentHost_Rejected(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("evil.test"); ok {
		t.Fatal("unrelated host must reject")
	}
}

func TestAllowList_WildcardHost_Matches_Subdomain(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("img.cdn.example.test"); !ok {
		t.Fatal("wildcard subdomain should match")
	}
}

func TestAllowList_WildcardHost_DoesNotMatch_Base(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("cdn.example.test"); ok {
		t.Fatal("wildcard must not match its base")
	}
}

func TestAllowList_WildcardHost_DoesNotMatchAcrossLabels(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("a.b.cdn.example.test"); ok {
		t.Fatal("wildcard must not match across labels")
	}
}

func TestAllowList_RejectsLoopbackIPv4(t *testing.T) {
	a := mustAllow(t)
	for _, h := range []string{"127.0.0.1", "127.1.2.3"} {
		if ok, _ := a.Allows(h); ok {
			t.Fatalf("loopback %s must reject", h)
		}
	}
}

func TestAllowList_RejectsLoopbackIPv6(t *testing.T) {
	a := mustAllow(t)
	for _, h := range []string{"::1", "[::1]"} {
		if ok, _ := a.Allows(h); ok {
			t.Fatalf("v6 loopback %s must reject", h)
		}
	}
}

func TestAllowList_RejectsLinkLocalIPv4(t *testing.T) {
	a := mustAllow(t)
	for _, h := range []string{"169.254.169.254", "169.254.0.1"} {
		if ok, _ := a.Allows(h); ok {
			t.Fatalf("link-local %s must reject (cloud metadata)", h)
		}
	}
}

func TestAllowList_RejectsLinkLocalIPv6(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("fe80::1"); ok {
		t.Fatal("fe80:: must reject")
	}
}

func TestAllowList_RejectsPrivateIPv4Ranges(t *testing.T) {
	a := mustAllow(t)
	cases := []string{"10.0.0.1", "10.255.255.255", "172.16.0.1", "172.31.255.255", "192.168.1.1"}
	for _, h := range cases {
		if ok, _ := a.Allows(h); ok {
			t.Fatalf("private %s must reject", h)
		}
	}
}

func TestAllowList_RejectsUniqueLocalIPv6(t *testing.T) {
	a := mustAllow(t)
	for _, h := range []string{"fc00::1", "fd12:3456:789a::1"} {
		if ok, _ := a.Allows(h); ok {
			t.Fatalf("ULA %s must reject", h)
		}
	}
}

func TestAllowList_RejectsZeroAddress(t *testing.T) {
	a := mustAllow(t)
	for _, h := range []string{"0.0.0.0", "::"} {
		if ok, _ := a.Allows(h); ok {
			t.Fatalf("zero %s must reject", h)
		}
	}
}

func TestAllowList_RejectsMulticastIPv4(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("224.0.0.1"); ok {
		t.Fatal("multicast must reject")
	}
}

func TestAllowList_RejectsBroadcastIPv4(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("255.255.255.255"); ok {
		t.Fatal("broadcast must reject")
	}
}

func TestAllowList_RejectsAWSMetadataHost(t *testing.T) {
	a, err := NewAllowList([]string{"169.254.169.254"})
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := a.Allows("169.254.169.254"); ok {
		t.Fatal("AWS metadata host must be rejected unconditionally")
	}
}

func TestAllowList_RejectsGCPMetadataHost(t *testing.T) {
	a, err := NewAllowList([]string{"metadata.google.internal"})
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := a.Allows("metadata.google.internal"); ok {
		t.Fatal("GCP metadata host must be rejected unconditionally")
	}
}

func TestAllowList_AllowsExplicitPublicIP(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("8.8.8.8"); !ok {
		t.Fatal("explicit public IP must match")
	}
}

func TestAllowList_LowercaseInsensitive(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("API.Example.Test"); !ok {
		t.Fatal("case-insensitive match expected")
	}
}

func TestAllowList_EmptyAllowList_RejectsAll(t *testing.T) {
	a, err := NewAllowList(nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := a.Allows("anything.test"); ok {
		t.Fatal("empty list must reject all")
	}
}

func TestAllowList_PortIgnored(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("api.example.test:8443"); !ok {
		t.Fatal("port suffix must be ignored")
	}
}

func TestAllowList_RejectsUserInfo(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("user@api.example.test"); ok {
		t.Fatal("userinfo in host must reject")
	}
}

func TestAllowList_RejectsTrailingDotMismatch(t *testing.T) {
	a := mustAllow(t)
	if ok, _ := a.Allows("api.example.test."); !ok {
		t.Fatal("trailing dot must be normalised away")
	}
}

func TestAllowList_RejectsDecimalEncodedIP(t *testing.T) {
	a, err := NewAllowList([]string{"my.public.host"})
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := a.Allows("2130706433"); ok {
		t.Fatal("decimal-encoded IP must reject")
	}
}

func TestAllowList_DenyMetadataHostsExported(t *testing.T) {
	if len(DenyMetadataHosts) == 0 {
		t.Fatal("DenyMetadataHosts must list at least AWS/GCP")
	}
	found := map[string]bool{"169.254.169.254": false, "metadata.google.internal": false}
	for _, h := range DenyMetadataHosts {
		if _, ok := found[h]; ok {
			found[h] = true
		}
	}
	for h, ok := range found {
		if !ok {
			t.Fatalf("DenyMetadataHosts missing %s", h)
		}
	}
}

func TestAllowList_NormalisedHostReturned(t *testing.T) {
	a := mustAllow(t)
	ok, h := a.Allows("API.Example.Test:443")
	if !ok || h != "api.example.test" {
		t.Fatalf("got allow=%v host=%q", ok, h)
	}
}
