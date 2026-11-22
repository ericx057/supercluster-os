package s3

import (
	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func sseAlgorithmForMode(mode string) string {
	switch mode {
	case "sse-kms":
		return "aws:kms"
	case "sse-s3", "sse-c":
		return "AES256"
	default:
		return "AES256" // mode was validated upstream
	}
}

// Caller-supplied SSE fields are overwritten: the adapter is the authority on
// data-at-rest encryption. The zero value (before Connect) is a no-op.
type EncryptionCoercer struct {
	policy base.EncryptionPolicy
	mode   string
	keyARN string
}

func NewEncryptionCoercer(restricted bool, sseMode, keyARN string) (EncryptionCoercer, error) {
	policy, err := base.NewEncryptionPolicy(restricted, sseMode, keyARN)
	if err != nil {
		return EncryptionCoercer{}, err
	}
	return EncryptionCoercer{
		policy: policy,
		mode:   sseMode,
		keyARN: keyARN,
	}, nil
}

// Returns a copy; the input is not mutated. Errors only when the policy is invalid for writes.
func (c EncryptionCoercer) CoercePut(in PutObjectInput) (PutObjectInput, error) {
	if c.mode == "" {
		return in, nil
	}

	// Re-validated so a misconfigured coercer cannot ship plaintext on RESTRICTED sources.
	if err := c.policy.CheckWrite(); err != nil {
		return PutObjectInput{}, core.New(core.PERMISSION_DENIED, "object_storage_restricted_requires_kms")
	}

	out := in
	out.SSEAlgorithm = sseAlgorithmForMode(c.mode)
	if c.mode == "sse-kms" {
		out.SSEKMSKeyID = c.keyARN
	} else {
		out.SSEKMSKeyID = ""
	}
	return out, nil
}

func (c EncryptionCoercer) CoerceCopy(in CopyObjectInput) (CopyObjectInput, error) {
	if c.mode == "" {
		return in, nil
	}

	if err := c.policy.CheckWrite(); err != nil {
		return CopyObjectInput{}, core.New(core.PERMISSION_DENIED, "object_storage_restricted_requires_kms")
	}

	out := in
	out.SSEAlgorithm = sseAlgorithmForMode(c.mode)
	if c.mode == "sse-kms" {
		out.SSEKMSKeyID = c.keyARN
	} else {
		out.SSEKMSKeyID = ""
	}
	return out, nil
}
