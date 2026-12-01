// Package boot holds the mTLS and etcd wiring shared by the gateway binaries.
package boot

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// A configured but unloadable cert or CA is fatal, never a silent fallback.
func ServerTLS(cert, key, ca string) (*tls.Config, error) {
	keyPair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, fmt.Errorf("load server cert/key (%s, %s): %w", cert, key, err)
	}
	caBytes, err := os.ReadFile(ca)
	if err != nil {
		return nil, fmt.Errorf("read CA bundle %s: %w", ca, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("CA bundle %q contained no usable certificates", ca)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{keyPair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

// TLS 1.2 is kept for a load balancer hop; suites are limited to ECDHE AEAD.
func ServerTLSNoClientCert(cert, key string) (*tls.Config, error) {
	keyPair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, fmt.Errorf("load server cert/key (%s, %s): %w", cert, key, err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{keyPair}, ClientAuth: tls.NoClientCert, MinVersion: tls.VersionTLS12,
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
			tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256, tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
		},
	}, nil
}

// Every gateway listener requires a client cert, so dialing without one fails at the
// handshake with an error that never mentions the certificate.
func ClientTLS(cert, key, ca string) (*tls.Config, error) {
	keyPair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, fmt.Errorf("load client cert/key (%s, %s): %w", cert, key, err)
	}
	caBytes, err := os.ReadFile(ca)
	if err != nil {
		return nil, fmt.Errorf("read CA bundle %s: %w", ca, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, fmt.Errorf("CA bundle %q contained no usable certificates", ca)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{keyPair},
		RootCAs:      pool,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

// A ceiling that divides to 0 per replica would deny all traffic.
func ValidateReplicaCeilings(ceilings map[string]int, replicas int) error {
	if replicas < 1 {
		return fmt.Errorf("GATEWAY_REPLICAS must be >= 1, got %d", replicas)
	}
	for name, v := range ceilings {
		if v/replicas < 1 {
			return fmt.Errorf("%s=%d cannot be divided across GATEWAY_REPLICAS=%d (floor < 1); raise the ceiling or lower the replica count", name, v, replicas)
		}
	}
	return nil
}

const etcdDialTimeout = 5 * time.Second

// cert/key are optional, both or neither: CA-only suffices for etcd without client-cert auth.
func EtcdClient(endpoints []string, cert, key, ca string, allowInsecure bool) (*clientv3.Client, error) {
	c := clientv3.Config{Endpoints: endpoints, DialTimeout: etcdDialTimeout}
	if !allowInsecure {
		if ca == "" {
			return nil, fmt.Errorf("etcd ca bundle required (server trust would fall back to system roots, which never signed the private etcd CA)")
		}
		caBytes, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("etcd ca bundle: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, fmt.Errorf("etcd ca bundle %q: no usable certificates", ca)
		}
		tlsCfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
		if cert != "" || key != "" {
			if cert == "" || key == "" {
				return nil, fmt.Errorf("etcd mutual TLS: both cert and key must be set, got cert=%t key=%t", cert != "", key != "")
			}
			keyPair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return nil, fmt.Errorf("etcd cert/key: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{keyPair}
		}
		c.TLS = tlsCfg
	}
	return clientv3.New(c)
}
