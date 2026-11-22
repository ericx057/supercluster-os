package snowflake

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"

	"github.com/youmark/pkcs8"
)

func testRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func pemOf(typ string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
}

func TestParseRSAPrivateKey(t *testing.T) {
	key := testRSAKey(t)
	plain, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := pkcs8.MarshalPrivateKey(key, []byte("s3cret"), nil)
	if err != nil {
		t.Fatal(err)
	}
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ecDER, err := x509.MarshalPKCS8PrivateKey(ec)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name       string
		pem        []byte
		passphrase string
		wantErr    string
	}{
		{"unencrypted", pemOf("PRIVATE KEY", plain), "", ""},
		{"encrypted", pemOf("ENCRYPTED PRIVATE KEY", enc), "s3cret", ""},
		{"encrypted without passphrase", pemOf("ENCRYPTED PRIVATE KEY", enc), "", "no passphrase"},
		{"encrypted wrong passphrase", pemOf("ENCRYPTED PRIVATE KEY", enc), "nope", "decrypt"},
		{"passphrase for unencrypted key", pemOf("PRIVATE KEY", plain), "s3cret", "not encrypted"},
		{"pkcs1 block", pemOf("RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(key)), "", "want PKCS8"},
		{"ecdsa key", pemOf("PRIVATE KEY", ecDER), "", "want RSA"},
		{"not pem", []byte("garbage"), "", "not PEM"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseRSAPrivateKey(tc.pem, tc.passphrase)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !got.Equal(key) {
				t.Fatal("parsed key differs from the original")
			}
		})
	}
}
