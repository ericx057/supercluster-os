package audit

import "testing"

func TestScanner_RejectsSpoofedSHA256PrefixPII(t *testing.T) {
	if err := checkString("sha256:alice@example.com", "field"); err == nil {
		t.Fatal("expected spoofed sha256: prefix with email to be rejected")
	}
	validHash := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if err := checkString(validHash, "field"); err != nil {
		t.Fatalf("expected valid sha256 digest to pass, got %v", err)
	}
}
