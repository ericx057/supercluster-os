package s3

import (
	"errors"
	"strings"
)

// A NoSuchKey never poisons: the credential round-trip succeeded.
func isPoisonError(err error) bool {
	if err == nil {
		return false
	}
	switch {
	case errors.Is(err, ErrSignatureMismatch),
		errors.Is(err, ErrInvalidAccessKeyId):
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range poisonStringMatches {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

// Kept narrow: each entry must survive the single-transient-flake counter-example.
var poisonStringMatches = []string{
	"expiredtoken",
	"expiredcredentials",
	"signaturedoesnotmatch",
	"invalidaccesskeyid",
	"tls: handshake",
	"no such host",
	"dial tcp",
}
