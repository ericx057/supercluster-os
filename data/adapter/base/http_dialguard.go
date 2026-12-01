package base

import (
	"context"
	"net"
	"net/http"
	"syscall"
	"time"
)

const dialGuardRefusal = "blocked by SSRF dial guard"

// Control runs once per resolved candidate address, so every Happy-Eyeballs
// candidate is checked.
func NewGuardedDialer(al AllowList) *net.Dialer {
	return &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			ip := net.ParseIP(host)
			if ip == nil || !al.AllowsIP(ip) {
				return &net.AddrError{Err: dialGuardRefusal, Addr: address}
			}
			return nil
		},
	}
}

func NewGuardedHTTPClient(al AllowList, timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	d := NewGuardedDialer(al)
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return d.DialContext(ctx, network, addr)
	}
	return &http.Client{Timeout: timeout, Transport: t}
}
