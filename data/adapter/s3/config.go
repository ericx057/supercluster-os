package s3

import (
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// The zero value is not a valid mode, so a missing default fails instead of granting ambient IAM.
type AuthMode string

const (
	AuthIAM        AuthMode = "iam"
	AuthStatic     AuthMode = "static"
	AuthAssumeRole AuthMode = "assume_role"
)

type SSEMode string

const (
	SSES3  SSEMode = "sse-s3"
	SSEKMS SSEMode = "sse-kms"
	SSEC   SSEMode = "sse-c"
)

// S3 returns at most 1000 keys per call; the adapter paginates up to this.
const defaultMaxList = 10000

const hardMaxList = 10000

const defaultStreamThreshold int64 = 1 << 20

// Below this, chunked-encoding overhead exceeds the benefit.
const minStreamThreshold int64 = 4096

const defaultStatementTimeout = 30 * time.Second

const defaultMaxInFlight = 1000

// Larger values are typos, not tuning.
const maxAllowedInFlight = 1_000_000

// Never log: SecretRef and KMSKeyARN can carry sensitive identifiers.
type S3Config struct {
	Region string

	Auth        AuthMode
	SecretRef   string
	RoleARN     string
	ExternalID  string
	SessionName string

	Buckets []string

	AllowedPrefixes []string

	SSEMode    SSEMode
	KMSKeyARN  string
	Restricted bool

	MaxList int

	StreamThreshold int64

	StatementTimeout time.Duration

	MaxInFlight int
}

// Rejections return INVALID_QUERY with an s3_config_<rule> token
// and never echo the offending value.
func ParseS3Config(cfg core.ConnectionConfig) (S3Config, error) {
	opts := cfg.Options
	if opts == nil {
		opts = map[string]string{}
	}

	var out S3Config

	out.Region = strings.TrimSpace(opts["region"])
	if out.Region == "" {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_region_required")
	}

	authStr := opts["auth"]
	if authStr == "" {
		out.Auth = AuthIAM
	} else {
		switch AuthMode(authStr) {
		case AuthIAM, AuthStatic, AuthAssumeRole:
			out.Auth = AuthMode(authStr)
		default:
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_auth_unknown")
		}
	}

	// From the secret_ref option, not cfg.SecretRef.
	out.SecretRef = opts["secret_ref"]
	out.RoleARN = opts["role_arn"]
	out.ExternalID = opts["external_id"]
	out.SessionName = opts["session_name"]

	if out.Auth == AuthStatic && out.SecretRef == "" {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_static_secret_required")
	}
	if out.Auth == AuthAssumeRole && out.RoleARN == "" {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_assume_role_arn_required")
	}

	bucketsRaw := opts["buckets"]
	if strings.TrimSpace(bucketsRaw) == "" {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_buckets_required")
	}
	bucketParts := strings.Split(bucketsRaw, ",")
	buckets := make([]string, 0, len(bucketParts))
	seen := make(map[string]struct{}, len(bucketParts))
	for _, p := range bucketParts {
		b := strings.TrimSpace(p)
		if b == "" {
			continue
		}
		if _, dup := seen[b]; !dup {
			seen[b] = struct{}{}
			buckets = append(buckets, b)
		}
	}
	if len(buckets) == 0 {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_buckets_required")
	}
	out.Buckets = buckets

	prefixesRaw := opts["allowed_prefixes"]
	if strings.TrimSpace(prefixesRaw) == "" {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_prefixes_required")
	}
	prefixParts := strings.Split(prefixesRaw, ",")
	prefixes := make([]string, 0, len(prefixParts))
	seenPfx := make(map[string]struct{}, len(prefixParts))
	for _, p := range prefixParts {
		// Empty CSV entries are rejected, not skipped.
		canonical, err := canonicalPrefix(p)
		if err != nil {
			return S3Config{}, err
		}
		if _, dup := seenPfx[canonical]; !dup {
			seenPfx[canonical] = struct{}{}
			prefixes = append(prefixes, canonical)
		}
	}
	out.AllowedPrefixes = prefixes

	sseModeStr := opts["sse_mode"]
	if sseModeStr == "" {
		out.SSEMode = SSES3
	} else {
		switch SSEMode(sseModeStr) {
		case SSES3, SSEKMS, SSEC:
			out.SSEMode = SSEMode(sseModeStr)
		default:
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_sse_unknown")
		}
	}

	out.KMSKeyARN = opts["kms_key_arn"]

	switch opts["restricted"] {
	case "", "false":
		out.Restricted = false
	case "true":
		out.Restricted = true
	default:
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_restricted_invalid_bool")
	}
	// Restricted sources must use SSE-KMS with a key; anything else weakens encryption.
	if out.Restricted && (out.SSEMode != SSEKMS || out.KMSKeyARN == "") {
		return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_restricted_requires_kms")
	}

	if s := opts["max_list"]; s == "" {
		out.MaxList = defaultMaxList
	} else {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_max_list_parse")
		}
		if n <= 0 {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_max_list_invalid")
		}
		if n > int64(hardMaxList) {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_max_list_over_hard_cap")
		}
		out.MaxList = int(n)
	}

	if s := opts["stream_threshold"]; s == "" {
		out.StreamThreshold = defaultStreamThreshold
	} else {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_stream_threshold_parse")
		}
		if n < minStreamThreshold {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_stream_threshold_below_min")
		}
		out.StreamThreshold = n
	}

	if s := opts["statement_timeout"]; s == "" {
		out.StatementTimeout = defaultStatementTimeout
	} else {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_statement_timeout_invalid")
		}
		out.StatementTimeout = d
	}

	if s := opts["max_in_flight"]; s == "" {
		out.MaxInFlight = defaultMaxInFlight
	} else {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n <= 0 || n >= maxAllowedInFlight {
			return S3Config{}, core.New(core.INVALID_QUERY, "s3_config_max_in_flight_invalid")
		}
		out.MaxInFlight = int(n)
	}

	return out, nil
}

// Returns the original (undecoded) value with a trailing slash; decoding only feeds
// the traversal checks. Offending values are never echoed.
func canonicalPrefix(raw string) (string, error) {
	p := strings.TrimSpace(raw)

	if p == "" {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_empty")
	}

	if strings.ContainsRune(p, '\x00') {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_invalid")
	}

	if strings.HasPrefix(p, "/") {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_invalid")
	}

	// A %25 survives one PathUnescape still encoded, so a later decode could turn
	// %252E into "."; any %25 is treated as an evasion attempt.
	if strings.Contains(strings.ToUpper(p), "%25") {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_invalid")
	}

	decoded, err := url.PathUnescape(p)
	if err != nil {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_invalid")
	}

	if strings.ContainsRune(decoded, '\x00') {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_invalid")
	}

	if strings.Contains(decoded, "..") || strings.Contains(p, "..") {
		return "", core.New(core.INVALID_QUERY, "s3_config_prefix_traversal")
	}

	// "data/" must not match "data-export/file.csv".
	if !strings.HasSuffix(p, "/") {
		p += "/"
	}

	return p, nil
}
