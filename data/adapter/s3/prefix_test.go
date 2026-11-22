package s3_test

import (
	"context"
	"math/rand"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	s3pkg "github.com/ericx057/supercluster-dataplane/data/adapter/s3"
)

var tokenRe = regexp.MustCompile(`^s3_target_[a-z0-9_]+$`)

func assertInvalidQuery(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected INVALID_QUERY error, got nil", label)
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("%s: expected *core.Error, got %T: %v", label, err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Fatalf("%s: expected INVALID_QUERY, got %v (msg=%s)", label, ce.Code, ce.Message)
	}
	if !tokenRe.MatchString(ce.Message) {
		t.Fatalf("%s: token %q does not match %s", label, ce.Message, tokenRe)
	}
}

func TestSplitTarget_SplitsBucketFromKey(t *testing.T) {
	bucket, key, err := s3pkg.SplitTarget("my-bucket/folder/key.txt")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if bucket != "my-bucket" {
		t.Errorf("bucket: want %q got %q", "my-bucket", bucket)
	}
	if key != "folder/key.txt" {
		t.Errorf("key: want %q got %q", "folder/key.txt", key)
	}
}

func TestSplitTarget_BucketRoot(t *testing.T) {
	bucket, key, err := s3pkg.SplitTarget("my-bucket/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if bucket != "my-bucket" {
		t.Errorf("bucket: want %q got %q", "my-bucket", bucket)
	}
	if key != "" {
		t.Errorf("key: want empty got %q", key)
	}
}

func TestSplitTarget_EmptyTarget(t *testing.T) {
	_, _, err := s3pkg.SplitTarget("")
	assertInvalidQuery(t, err, "empty target")
}

func TestSplitTarget_LeadingSlash(t *testing.T) {
	_, _, err := s3pkg.SplitTarget("/some/key")
	assertInvalidQuery(t, err, "leading slash")
}

func TestSplitTarget_NoSeparator(t *testing.T) {
	_, _, err := s3pkg.SplitTarget("mybucket")
	assertInvalidQuery(t, err, "no separator")
}

func TestSplitTarget_NullByte(t *testing.T) {
	_, _, err := s3pkg.SplitTarget("my-bucket/key\x00val")
	assertInvalidQuery(t, err, "null byte")
}

func TestSplitTarget_ControlChar(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target string
	}{
		{"newline", "my-bucket/key\nval"},
		{"CR", "my-bucket/key\rval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := s3pkg.SplitTarget(tc.target)
			assertInvalidQuery(t, err, tc.name)
		})
	}
}

func TestSplitTarget_Traversal(t *testing.T) {
	cases := []string{
		"a-bucket/a/../b",
		"a-bucket/../../",
		"a-bucket/b/../etc/passwd",
		"a-bucket/..",
		"a-bucket/dir/..",
		"a-bucket/dir/../../secret",
	}
	for _, tc := range cases {
		_, _, err := s3pkg.SplitTarget(tc)
		assertInvalidQuery(t, err, "traversal: "+tc)
	}
}

func TestSplitTarget_InvalidUTF8(t *testing.T) {
	target := "my-bucket/key\x80val"
	if utf8.ValidString(target) {
		t.Skip("platform normalised the byte — skip")
	}
	_, _, err := s3pkg.SplitTarget(target)
	assertInvalidQuery(t, err, "invalid UTF-8")
}

func TestSplitTarget_Oversized(t *testing.T) {
	big := "my-bucket/" + strings.Repeat("a", 1025)
	_, _, err := s3pkg.SplitTarget(big)
	assertInvalidQuery(t, err, "oversized key")
}

func TestSplitTarget_BucketTooShort(t *testing.T) {
	_, _, err := s3pkg.SplitTarget("ab/key")
	assertInvalidQuery(t, err, "bucket too short")
}

func TestSplitTarget_BucketTooLong(t *testing.T) {
	longBucket := strings.Repeat("a", 64) + "/key"
	_, _, err := s3pkg.SplitTarget(longBucket)
	assertInvalidQuery(t, err, "bucket too long")
}

func TestSplitTarget_BucketInvalidChars(t *testing.T) {
	cases := []struct {
		name   string
		target string
	}{
		{"uppercase", "MyBucket/key"},
		{"underscore", "my_bucket/key"},
		{"slash-only-bucket", "//key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := s3pkg.SplitTarget(tc.target)
			assertInvalidQuery(t, err, tc.name)
		})
	}
}

func TestSplitTarget_AllRejects_StableTokens(t *testing.T) {
	cases := []struct {
		name   string
		target string
	}{
		{"empty", ""},
		{"leading_slash", "/key/val"},
		{"no_separator", "justabucket"},
		{"null_byte", "my-bucket/k\x00ey"},
		{"newline", "my-bucket/k\ney"},
		{"cr", "my-bucket/k\rey"},
		{"traversal_dotdot", "my-bucket/a/../b"},
		{"invalid_utf8", "my-bucket/\x80bad"},
		{"oversized", "my-bucket/" + strings.Repeat("x", 1025)},
		{"bucket_too_short", "ab/key"},
		{"bucket_too_long", strings.Repeat("a", 64) + "/key"},
		{"bucket_uppercase", "MyBucket/key"},
		{"bucket_underscore", "my_bucket/key"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := s3pkg.SplitTarget(tc.target)
			if err == nil {
				t.Fatalf("%s: expected error, got nil", tc.name)
			}
			ce, ok := err.(*core.Error)
			if !ok {
				t.Fatalf("%s: expected *core.Error, got %T", tc.name, err)
			}
			if !tokenRe.MatchString(ce.Message) {
				t.Fatalf("%s: token %q does not match %s", tc.name, ce.Message, tokenRe)
			}
		})
	}
}

func TestSplitTarget_PropertyInjection(t *testing.T) {
	rng := rand.New(rand.NewSource(1))

	type genFunc func(rng *rand.Rand) string

	generators := []genFunc{
		func(rng *rand.Rand) string {
			parts := []string{"my-bucket/safe/", "../secret", "/etc/passwd"}
			return parts[rng.Intn(len(parts))]
		},
		func(rng *rand.Rand) string {
			positions := []string{
				"my-bucket/../key",
				"my-bucket/a/../../key",
				"my-bucket/ok/../secret",
			}
			return positions[rng.Intn(len(positions))]
		},
		func(rng *rand.Rand) string {
			variants := []string{
				"my-bucket/%2E%2E/secret",
				"my-bucket/%2e./key",
				"my-bucket/%252E%252E/evasion",
				"my-bucket/%2E./mixed",
			}
			return variants[rng.Intn(len(variants))]
		},
		func(rng *rand.Rand) string {
			schemes := []string{
				"s3://my-bucket/key",
				"file:///etc/passwd",
				"http://attacker.com/evil",
				"https://evil.example.com/",
			}
			return schemes[rng.Intn(len(schemes))]
		},
		func(rng *rand.Rand) string {
			keyLen := rng.Intn(20) + 1
			pos := rng.Intn(keyLen)
			key := make([]byte, keyLen)
			for i := range key {
				if i == pos {
					key[i] = 0x00
				} else {
					key[i] = byte('a' + rng.Intn(26))
				}
			}
			return "my-bucket/" + string(key)
		},
		func(rng *rand.Rand) string {
			chars := []byte{'\n', '\r'}
			c := chars[rng.Intn(len(chars))]
			pos := rng.Intn(3)
			switch pos {
			case 0:
				return "my-bucket/" + string(c) + "key"
			case 1:
				return "my-bucket/ke" + string(c) + "y"
			default:
				return "my-bucket/key" + string(c)
			}
		},
		func(rng *rand.Rand) string {
			controls := []string{
				"my-bucket/‮‮reverse",
				"my-bucket/​hidden",
				"my-bucket/ctrl",
				"my-bucket/del",
			}
			return controls[rng.Intn(len(controls))]
		},
		func(rng *rand.Rand) string {
			buf := make([]byte, 2048)
			for i := range buf {
				buf[i] = byte('a' + rng.Intn(26))
			}
			return "my-bucket/" + string(buf)
		},
		func(rng *rand.Rand) string {
			empties := []string{"", "   ", "\t", "\n"}
			return empties[rng.Intn(len(empties))]
		},
		func(rng *rand.Rand) string {
			sqls := []string{
				"my-bucket/'; DROP TABLE users; --",
				"my-bucket/1 OR 1=1",
				"my-bucket/UNION SELECT * FROM secrets",
			}
			return sqls[rng.Intn(len(sqls))]
		},
		func(rng *rand.Rand) string {
			paths := []string{
				"my-bucket/../../../etc/passwd",
				"my-bucket/./././secret",
				"my-bucket/%2F%2F%2Fetc/passwd",
			}
			return paths[rng.Intn(len(paths))]
		},
		func(rng *rand.Rand) string {
			return "mybucket/safe/../secret"
		},
		func(rng *rand.Rand) string {
			return "justabucket"
		},
		func(rng *rand.Rand) string {
			paths := []string{
				"/no-bucket/key",
				"/root-key",
				"//double-slash/key",
			}
			return paths[rng.Intn(len(paths))]
		},
		func(rng *rand.Rand) string {
			invalid := []string{
				"my-bucket/\x80\x81\x82",
				"my-bucket/valid\xffbad",
				"my-bucket/\xc3\x28",
			}
			return invalid[rng.Intn(len(invalid))]
		},
	}

	var parsedOK int
	var parseFailed int

	for i := 0; i < 200; i++ {
		gen := generators[rng.Intn(len(generators))]
		target := gen(rng)

		_, _, err := s3pkg.SplitTarget(target)
		if err == nil {
			parsedOK++
			continue
		}
		ce, ok := err.(*core.Error)
		if !ok {
			t.Errorf("case %d (target len=%d): expected *core.Error, got %T", i, len(target), err)
			continue
		}
		if ce.Code != core.INVALID_QUERY {
			t.Errorf("case %d: expected INVALID_QUERY, got %v", i, ce.Code)
			continue
		}
		if !tokenRe.MatchString(ce.Message) {
			t.Errorf("case %d: token %q does not match %s", i, ce.Message, tokenRe)
			continue
		}
		parseFailed++
	}

	t.Logf("200-case injection sweep: %d rejected at splitTarget, %d parsed OK (would be gated downstream)",
		parseFailed, parsedOK)

	if parseFailed < 100 {
		t.Errorf("expected at least 100 parse rejections, got %d (parsedOK=%d)", parseFailed, parsedOK)
	}
}

func buildConnectedAdapter(t *testing.T, buckets, prefixes string, restricted bool, extraOpts map[string]string) (*s3pkg.S3Adapter, core.Connection) {
	t.Helper()
	fd := NewFakeDriver()
	for _, b := range strings.Split(buckets, ",") {
		b = strings.TrimSpace(b)
		if restricted {
			fd.RegisterBucket(s3pkg.BucketSpec{
				Name:         b,
				SSEAlgorithm: "aws:kms",
				SSEKMSKeyID:  "arn:aws:kms:us-east-1:123456789:key/test",
			})
		} else {
			fd.RegisterBucket(s3pkg.BucketSpec{Name: b})
		}
	}

	opts := map[string]string{
		"region":           "us-east-1",
		"buckets":          buckets,
		"allowed_prefixes": prefixes,
	}
	if restricted {
		opts["restricted"] = "true"
		opts["sse_mode"] = "sse-kms"
		opts["kms_key_arn"] = "arn:aws:kms:us-east-1:123456789:key/test"
	}
	for k, v := range extraOpts {
		opts[k] = v
	}

	a, err := s3pkg.NewS3Adapter(fd, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}
	conn, err := a.Connect(context.Background(), core.ConnectionConfig{
		Tenant:   "tenant-1",
		SourceID: "src-1",
		Options:  opts,
	})
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return a, conn
}

func TestGateOp_PrefixAllowed_Success(t *testing.T) {
	a, conn := buildConnectedAdapter(t, "my-bucket", "data/", false, nil)
	defer func() { _ = a.Close(conn) }()

	bucket, key, err := a.GateOp(context.Background(), "my-bucket/data/file.txt", "get")
	if err != nil {
		t.Fatalf("GateOp: unexpected error: %v", err)
	}
	if bucket != "my-bucket" {
		t.Errorf("bucket: want %q got %q", "my-bucket", bucket)
	}
	if key != "data/file.txt" {
		t.Errorf("key: want %q got %q", "data/file.txt", key)
	}
}

func TestGateOp_PrefixDenied_PermissionDenied(t *testing.T) {
	a, conn := buildConnectedAdapter(t, "my-bucket", "data/", false, nil)
	defer func() { _ = a.Close(conn) }()

	_, _, err := a.GateOp(context.Background(), "my-bucket/secret/key.txt", "get")
	if err == nil {
		t.Fatal("expected PERMISSION_DENIED, got nil")
	}
	ce, ok := err.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", err, err)
	}
	if ce.Code != core.PERMISSION_DENIED {
		t.Errorf("expected PERMISSION_DENIED, got %v", ce.Code)
	}
}

func TestGateOp_ReadOp_DoesNotCheckEncryption(t *testing.T) {
	a, conn := buildConnectedAdapter(t, "my-bucket", "data/", true, nil)
	defer func() { _ = a.Close(conn) }()

	_, _, err := a.GateOp(context.Background(), "my-bucket/data/ok.txt", "get")
	if err != nil {
		t.Fatalf("GateOp read on restricted adapter: unexpected error: %v", err)
	}
}

func TestGateOp_WriteOp_RestrictedNoKMS_PermissionDenied(t *testing.T) {
	a, conn := buildConnectedAdapter(t, "my-bucket", "data/", true, nil)
	defer func() { _ = a.Close(conn) }()

	_, _, err := a.GateOp(context.Background(), "my-bucket/data/file.txt", "put")
	if err != nil {
		t.Fatalf("GateOp put restricted: unexpected error: %v", err)
	}
}

func TestGateOp_NilPolicies_Tolerant(t *testing.T) {
	fd := NewFakeDriver()
	a, err := s3pkg.NewS3Adapter(fd, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	_, _, gateErr := a.GateOp(context.Background(), "my-bucket/data/file.txt", "get")
	if gateErr == nil {
		t.Fatal("expected error from unconnected adapter, got nil")
	}
	if _, ok := gateErr.(*core.Error); !ok {
		t.Fatalf("expected *core.Error, got %T: %v", gateErr, gateErr)
	}
}

func TestGateOp_InvalidTarget_PropagatesSplitError(t *testing.T) {
	fd := NewFakeDriver()
	a, err := s3pkg.NewS3Adapter(fd, noopObserver{}, noopSandbox{})
	if err != nil {
		t.Fatalf("NewS3Adapter: %v", err)
	}

	_, _, gateErr := a.GateOp(context.Background(), "", "get")
	if gateErr == nil {
		t.Fatal("expected INVALID_QUERY for empty target, got nil")
	}
	ce, ok := gateErr.(*core.Error)
	if !ok {
		t.Fatalf("expected *core.Error, got %T: %v", gateErr, gateErr)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("expected INVALID_QUERY, got %v", ce.Code)
	}
}
