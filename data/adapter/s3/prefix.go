package s3

import (
	"context"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// AWS limit, in UTF-8 bytes.
const s3KeyMaxBytes = 1024

const (
	s3BucketMinLen = 3
	s3BucketMaxLen = 63
)

// Accepts "<bucket>/<key...>" and "<bucket>/" (bucket root). Rejections return
// INVALID_QUERY with an s3_target_* token and never echo the target.
func SplitTarget(target string) (bucket, key string, err error) {
	return splitTarget(target)
}

func splitTarget(target string) (bucket, key string, err error) {
	if target == "" {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_empty")
	}

	if strings.ContainsRune(target, '\x00') {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_null_byte")
	}

	if strings.ContainsRune(target, '\n') || strings.ContainsRune(target, '\r') {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_control_char")
	}

	if !utf8.ValidString(target) {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_invalid_utf8")
	}

	if strings.HasPrefix(target, "/") {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_no_bucket")
	}

	slashIdx := strings.IndexByte(target, '/')
	if slashIdx < 0 {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_no_key_separator")
	}

	bucketPart := target[:slashIdx]
	keyPart := target[slashIdx+1:]

	if containsTraversal(keyPart) {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_traversal")
	}

	if len(keyPart) > s3KeyMaxBytes {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_oversized")
	}

	if len(bucketPart) < s3BucketMinLen || len(bucketPart) > s3BucketMaxLen {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_bucket_invalid_length")
	}

	if !validBucketName(bucketPart) {
		return "", "", core.New(core.INVALID_QUERY, "s3_target_bucket_invalid_chars")
	}

	return bucketPart, keyPart, nil
}

func containsTraversal(key string) bool {
	if strings.ContainsRune(key, '\x00') || strings.Contains(strings.ToLower(key), "%25") {
		return true
	}
	if hasRawTraversal(key) {
		return true
	}
	unescaped, err := url.PathUnescape(key)
	if err != nil {
		return true
	}
	return hasRawTraversal(unescaped)
}

func hasRawTraversal(key string) bool {
	if key == ".." {
		return true
	}
	if strings.HasPrefix(key, "../") || strings.HasPrefix(key, "..\\") {
		return true
	}
	if strings.HasSuffix(key, "/..") || strings.HasSuffix(key, "\\..") {
		return true
	}
	if strings.Contains(key, "/../") || strings.Contains(key, "../") || strings.Contains(key, "\\..\\") {
		return true
	}
	return false
}

func validBucketName(name string) bool {
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' {
			continue
		}
		if c >= '0' && c <= '9' {
			continue
		}
		if c == '.' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func (s *S3Adapter) GateOp(ctx context.Context, target, op string) (bucket, key string, err error) {
	return s.gateOp(ctx, target, op)
}

func (s *S3Adapter) gateOp(ctx context.Context, target, op string) (string, string, error) {
	bucket, key, err := splitTarget(target)
	if err != nil {
		return "", "", err
	}

	if gateErr := s.Gate(ctx, bucket, key, op); gateErr != nil {
		return "", "", gateErr
	}

	return bucket, key, nil
}
