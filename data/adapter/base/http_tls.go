package base

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
)

type x509Certificate = x509.Certificate

var pinRE = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)

type TLSPolicyOptions struct {
	// MinVersionWire is the TLS version as a uint16; zero means TLS 1.3.
	MinVersionWire uint16
	// PinSHA256 is the optional hex SHA256 fingerprint of the leaf certificate.
	PinSHA256   string
	MTLSCertPEM string
	MTLSKeyPEM  string
}

type TLSPolicy struct {
	minVersion uint16
	pinDigest  []byte
	cert       *tls.Certificate
}

func NewTLSPolicy(o TLSPolicyOptions) (*TLSPolicy, error) {
	p := &TLSPolicy{}

	switch o.MinVersionWire {
	case 0, 0x0304:
		p.minVersion = tls.VersionTLS13
	case 0x0303:
		p.minVersion = tls.VersionTLS12
	default:
		return nil, fmt.Errorf("http_tls_min_version_unsupported: %x", o.MinVersionWire)
	}

	if o.PinSHA256 != "" {
		if !pinRE.MatchString(o.PinSHA256) {
			return nil, errors.New("http_tls_pin_invalid_format")
		}
		raw, err := hex.DecodeString(o.PinSHA256)
		if err != nil {
			return nil, fmt.Errorf("http_tls_pin_invalid_format: %w", err)
		}
		p.pinDigest = raw
	}

	if o.MTLSCertPEM != "" || o.MTLSKeyPEM != "" {
		if o.MTLSCertPEM == "" || o.MTLSKeyPEM == "" {
			return nil, errors.New("http_tls_mtls_pair_incomplete")
		}
		cert, err := tls.X509KeyPair([]byte(o.MTLSCertPEM), []byte(o.MTLSKeyPEM))
		if err != nil {
			return nil, fmt.Errorf("http_tls_mtls_load: %w", err)
		}
		p.cert = &cert
	}

	return p, nil
}

func (p *TLSPolicy) BuildConfig() (*tls.Config, error) {
	cfg := &tls.Config{
		MinVersion:         p.minVersion,
		InsecureSkipVerify: false, //nolint:gosec // hard-coded by policy
	}
	if p.cert != nil {
		cfg.Certificates = []tls.Certificate{*p.cert}
	}
	if p.pinDigest != nil {
		// VerifyConnection, unlike VerifyPeerCertificate, also runs on resumed sessions.
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("http_tls_no_peer_cert")
			}
			return p.VerifyPeerCertificate([][]byte{cs.PeerCertificates[0].Raw}, nil)
		}
	}
	return cfg, nil
}

func (p *TLSPolicy) VerifyPeerCertificate(rawCerts [][]byte, _ [][]*x509Certificate) error {
	if p.pinDigest == nil {
		return nil
	}
	if len(rawCerts) == 0 {
		return errors.New("http_tls_no_peer_cert")
	}
	sum := sha256.Sum256(rawCerts[0])
	// Constant-time compare so the pinned digest cannot be recovered by timing.
	if subtle.ConstantTimeCompare(sum[:], p.pinDigest) != 1 {
		return errors.New("http_tls_pin_mismatch")
	}
	return nil
}
