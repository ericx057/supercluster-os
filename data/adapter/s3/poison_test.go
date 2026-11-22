package s3

import (
	"errors"
	"testing"
)

func TestPoison_NilNotPoison(t *testing.T) {
	if isPoisonError(nil) {
		t.Error("nil err classified as poison")
	}
}

func TestPoison_SignatureMismatch_IsPoison(t *testing.T) {
	if !isPoisonError(ErrSignatureMismatch) {
		t.Error("ErrSignatureMismatch not classified as poison")
	}
}

func TestPoison_InvalidAccessKeyId_IsPoison(t *testing.T) {
	if !isPoisonError(ErrInvalidAccessKeyId) {
		t.Error("ErrInvalidAccessKeyId not classified as poison")
	}
}

func TestPoison_NoSuchKey_NotPoison(t *testing.T) {
	if isPoisonError(ErrNoSuchKey) {
		t.Error("ErrNoSuchKey classified as poison")
	}
}

func TestPoison_AccessDenied_NotPoison_Alone(t *testing.T) {
	if isPoisonError(ErrAccessDenied) {
		t.Error("ErrAccessDenied alone classified as poison")
	}
}

func TestPoison_ExpiredToken_StringMatch_IsPoison(t *testing.T) {
	err := errors.New("S3: ExpiredToken: STS session expired")
	if !isPoisonError(err) {
		t.Error("ExpiredToken string not classified as poison")
	}
}

func TestPoison_TLSHandshake_StringMatch_IsPoison(t *testing.T) {
	err := errors.New("tls: handshake failure with s3.amazonaws.com")
	if !isPoisonError(err) {
		t.Error("tls: handshake string not classified as poison")
	}
}

func TestPoison_DialTCP_StringMatch_IsPoison(t *testing.T) {
	err := errors.New("dial tcp 10.0.0.5:443: i/o timeout")
	if !isPoisonError(err) {
		t.Error("dial tcp string not classified as poison")
	}
}

func TestPoison_NoSuchHost_StringMatch_IsPoison(t *testing.T) {
	err := errors.New("lookup s3.invalid: no such host")
	if !isPoisonError(err) {
		t.Error("no such host string not classified as poison")
	}
}

func TestPoison_RandomError_NotPoison(t *testing.T) {
	err := errors.New("some unrelated transient error")
	if isPoisonError(err) {
		t.Error("random error classified as poison")
	}
}
