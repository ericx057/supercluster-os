package base

import (
	"context"
	"net"
	"strings"
	"testing"
)

func TestSourceDialFunc(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	ctx := context.Background()

	if _, err := SourceDialFunc(false)(ctx, "tcp", lis.Addr().String()); err == nil || !strings.Contains(err.Error(), "SSRF dial guard") {
		t.Errorf("loopback with private sources off: err = %v, want the guard", err)
	}
	c, err := SourceDialFunc(true)(ctx, "tcp", lis.Addr().String())
	if err != nil {
		t.Errorf("loopback with private sources on: %v", err)
	} else {
		c.Close()
	}
	if _, err := SourceDialFunc(true)(ctx, "tcp", "169.254.169.254:80"); err == nil || !strings.Contains(err.Error(), "SSRF dial guard") {
		t.Errorf("metadata with private sources on: err = %v, want the guard", err)
	}
}

func TestAllowPrivateSources(t *testing.T) {
	for v, want := range map[string]bool{"true": true, " TRUE ": true, "": false, "yes": false, "1": false, "tru": false} {
		if got := AllowPrivateSources(func(string) string { return v }); got != want {
			t.Errorf("%q: got %v, want %v", v, got, want)
		}
	}
}
