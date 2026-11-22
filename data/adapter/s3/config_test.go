package s3

import (
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func validBase() map[string]string {
	return map[string]string{
		"region":           "us-east-1",
		"auth":             "iam",
		"buckets":          "my-bucket",
		"allowed_prefixes": "data/",
	}
}

func assertInvalid(t *testing.T, err error, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want error %q, got nil", wantToken)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T (%v)", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != wantToken {
		t.Errorf("Message = %q, want %q", ce.Message, wantToken)
	}
}

func assertOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func withOpts(base map[string]string, overrides map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(overrides))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range overrides {
		if v == "\x00" {
			delete(out, k)
		} else {
			out[k] = v
		}
	}
	return out
}

const del = "\x00"

func TestParseS3Config_RegionRequired(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{"region": del})
	_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertInvalid(t, err, "s3_config_region_required")
}

func TestParseS3Config_AuthModes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		opts    map[string]string
		wantErr string
	}{
		{
			name: "iam_accepted",
			opts: withOpts(validBase(), map[string]string{"auth": "iam"}),
		},
		{
			name: "static_accepted",
			opts: withOpts(validBase(), map[string]string{
				"auth":       "static",
				"secret_ref": "vault://kv/data/aws",
			}),
		},
		{
			name: "assume_role_accepted",
			opts: withOpts(validBase(), map[string]string{
				"auth":     "assume_role",
				"role_arn": "arn:aws:iam::123456789012:role/data-reader",
			}),
		},
		{
			name:    "unknown_rejected",
			opts:    withOpts(validBase(), map[string]string{"auth": "unknown"}),
			wantErr: "s3_config_auth_unknown",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseS3Config(core.ConnectionConfig{Options: tc.opts})
			if tc.wantErr == "" {
				assertOK(t, err)
			} else {
				assertInvalid(t, err, tc.wantErr)
			}
		})
	}
}

func TestParseS3Config_StaticRequiresSecretRef(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{
		"auth":       "static",
		"secret_ref": del,
	})
	_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertInvalid(t, err, "s3_config_static_secret_required")
}

func TestParseS3Config_AssumeRoleRequiresArn(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{
		"auth":     "assume_role",
		"role_arn": del,
	})
	_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertInvalid(t, err, "s3_config_assume_role_arn_required")
}

func TestParseS3Config_BucketsRequired(t *testing.T) {
	t.Parallel()

	t.Run("missing_key", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"buckets": del})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_buckets_required")
	})

	t.Run("empty_value", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"buckets": ""})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_buckets_required")
	})

	t.Run("whitespace_only", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"buckets": "   "})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_buckets_required")
	})
}

func TestParseS3Config_AllowedPrefixesRequired(t *testing.T) {
	t.Parallel()

	t.Run("missing_key", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"allowed_prefixes": del})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_prefixes_required")
	})

	t.Run("empty_value", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"allowed_prefixes": ""})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_prefixes_required")
	})
}

func TestParseS3Config_PrefixCanonicalization(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		input     string
		canonical string
		wantErr   string
	}{
		{
			name:      "trailing_slash_preserved",
			input:     "documents/",
			canonical: "documents/",
		},
		{
			name:      "missing_trailing_slash_added",
			input:     "documents",
			canonical: "documents/",
		},
		{
			name:    "leading_slash_rejected",
			input:   "/documents/",
			wantErr: "s3_config_prefix_invalid",
		},
		{
			name:    "traversal_rejected",
			input:   "a/../b",
			wantErr: "s3_config_prefix_traversal",
		},
		{
			name:    "empty_after_trim_rejected",
			input:   "data/,,logs/",
			wantErr: "s3_config_prefix_empty",
		},
		{
			name:    "null_byte_rejected",
			input:   "a\x00b",
			wantErr: "s3_config_prefix_invalid",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{
				"allowed_prefixes": tc.input,
			})
			cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			if tc.wantErr != "" {
				assertInvalid(t, err, tc.wantErr)
				return
			}
			assertOK(t, err)
			if len(cfg.AllowedPrefixes) == 0 {
				t.Fatal("AllowedPrefixes is empty after valid parse")
			}
			if got := cfg.AllowedPrefixes[0]; got != tc.canonical {
				t.Errorf("AllowedPrefixes[0] = %q, want %q", got, tc.canonical)
			}
		})
	}
}

func TestParseS3Config_SSEMode(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		sseMode  string
		wantMode SSEMode
		wantErr  string
	}{
		{name: "sse_s3_accepted", sseMode: "sse-s3", wantMode: SSES3},
		{name: "sse_kms_accepted", sseMode: "sse-kms", wantMode: SSEKMS},
		{name: "sse_c_accepted", sseMode: "sse-c", wantMode: SSEC},
		{name: "missing_defaults_sse_s3", sseMode: "", wantMode: SSES3},
		{name: "unknown_rejected", sseMode: "aes256", wantErr: "s3_config_sse_unknown"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			overrides := map[string]string{}
			if tc.sseMode == "" {
				overrides["sse_mode"] = del
			} else {
				overrides["sse_mode"] = tc.sseMode
			}
			opts := withOpts(validBase(), overrides)
			cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			if tc.wantErr != "" {
				assertInvalid(t, err, tc.wantErr)
				return
			}
			assertOK(t, err)
			if cfg.SSEMode != tc.wantMode {
				t.Errorf("SSEMode = %q, want %q", cfg.SSEMode, tc.wantMode)
			}
		})
	}
}

func TestParseS3Config_RestrictedRequiresKMS(t *testing.T) {
	t.Parallel()

	t.Run("restricted_sse_s3_rejected", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{
			"restricted": "true",
			"sse_mode":   "sse-s3",
		})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_restricted_requires_kms")
	})

	t.Run("restricted_no_kms_key_rejected", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{
			"restricted":  "true",
			"sse_mode":    "sse-kms",
			"kms_key_arn": del,
		})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_restricted_requires_kms")
	})

	t.Run("restricted_sse_kms_with_key_accepted", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{
			"restricted":  "true",
			"sse_mode":    "sse-kms",
			"kms_key_arn": "arn:aws:kms:us-east-1:123456789012:key/my-key",
		})
		cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertOK(t, err)
		if !cfg.Restricted {
			t.Error("Restricted = false, want true")
		}
		if cfg.SSEMode != SSEKMS {
			t.Errorf("SSEMode = %q, want sse-kms", cfg.SSEMode)
		}
	})
}

func TestParseS3Config_MaxListDefault(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{"max_list": del})
	cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertOK(t, err)
	if cfg.MaxList != 10000 {
		t.Errorf("MaxList default = %d, want 10000", cfg.MaxList)
	}
}

func TestParseS3Config_MaxListBounds(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		val     string
		wantErr string
		wantN   int
	}{
		{name: "zero_rejected", val: "0", wantErr: "s3_config_max_list_invalid"},
		{name: "negative_rejected", val: "-1", wantErr: "s3_config_max_list_invalid"},
		{name: "over_hard_cap_rejected", val: "10001", wantErr: "s3_config_max_list_over_hard_cap"},
		{name: "at_hard_cap_accepted", val: "10000", wantN: 10000},
		{name: "non_numeric_rejected", val: "abc", wantErr: "s3_config_max_list_parse"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{"max_list": tc.val})
			cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			if tc.wantErr != "" {
				assertInvalid(t, err, tc.wantErr)
				return
			}
			assertOK(t, err)
			if cfg.MaxList != tc.wantN {
				t.Errorf("MaxList = %d, want %d", cfg.MaxList, tc.wantN)
			}
		})
	}
}

func TestParseS3Config_StreamThresholdDefault(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{"stream_threshold": del})
	cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertOK(t, err)
	const want int64 = 1 << 20
	if cfg.StreamThreshold != want {
		t.Errorf("StreamThreshold default = %d, want %d", cfg.StreamThreshold, want)
	}
}

func TestParseS3Config_StreamThresholdBounds(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		val     string
		wantErr string
		wantN   int64
	}{
		{name: "zero_rejected", val: "0", wantErr: "s3_config_stream_threshold_below_min"},
		{name: "below_min_rejected", val: "512", wantErr: "s3_config_stream_threshold_below_min"},
		{name: "at_min_accepted", val: "4096", wantN: 4096},
		{name: "non_numeric_rejected", val: "abc", wantErr: "s3_config_stream_threshold_parse"},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{"stream_threshold": tc.val})
			cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			if tc.wantErr != "" {
				assertInvalid(t, err, tc.wantErr)
				return
			}
			assertOK(t, err)
			if cfg.StreamThreshold != tc.wantN {
				t.Errorf("StreamThreshold = %d, want %d", cfg.StreamThreshold, tc.wantN)
			}
		})
	}
}

func TestParseS3Config_StatementTimeoutDefault(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{"statement_timeout": del})
	cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertOK(t, err)
	if cfg.StatementTimeout != 30*time.Second {
		t.Errorf("StatementTimeout default = %v, want 30s", cfg.StatementTimeout)
	}
}

func TestParseS3Config_StatementTimeoutBounds(t *testing.T) {
	t.Parallel()

	t.Run("zero_rejected", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"statement_timeout": "0"})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_statement_timeout_invalid")
	})

	t.Run("1s_accepted", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"statement_timeout": "1s"})
		cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertOK(t, err)
		if cfg.StatementTimeout != time.Second {
			t.Errorf("StatementTimeout = %v, want 1s", cfg.StatementTimeout)
		}
	})

	t.Run("5m_accepted", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"statement_timeout": "5m"})
		cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertOK(t, err)
		if cfg.StatementTimeout != 5*time.Minute {
			t.Errorf("StatementTimeout = %v, want 5m", cfg.StatementTimeout)
		}
	})

	t.Run("unparseable_rejected", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{"statement_timeout": "abc"})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_statement_timeout_invalid")
	})
}

func TestParseS3Config_MaxInFlightDefault(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{"max_in_flight": del})
	cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertOK(t, err)
	if cfg.MaxInFlight != 1000 {
		t.Errorf("MaxInFlight default = %d, want 1000", cfg.MaxInFlight)
	}
}

func TestParseS3Config_MaxInFlightBounds(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		val     string
		wantErr string
		wantN   int
	}{
		{name: "zero_rejected", val: "0", wantErr: "s3_config_max_in_flight_invalid"},
		{name: "negative_rejected", val: "-1", wantErr: "s3_config_max_in_flight_invalid"},
		{name: "one_accepted", val: "1", wantN: 1},
		{name: "ten_thousand_accepted", val: "10000", wantN: 10000},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{"max_in_flight": tc.val})
			cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			if tc.wantErr != "" {
				assertInvalid(t, err, tc.wantErr)
				return
			}
			assertOK(t, err)
			if cfg.MaxInFlight != tc.wantN {
				t.Errorf("MaxInFlight = %d, want %d", cfg.MaxInFlight, tc.wantN)
			}
		})
	}
}

func TestParseS3Config_NoEchoOfOffendingValue(t *testing.T) {
	t.Parallel()
	const secretSubstr = "PRIVATE"
	opts := withOpts(validBase(), map[string]string{
		"restricted":  "true",
		"sse_mode":    "sse-s3",
		"kms_key_arn": "arn:aws:kms:us-east-1:111122223333:key/" + secretSubstr,
	})
	_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if strings.Contains(err.Error(), secretSubstr) {
		t.Errorf("Error() leaks offending value %q: %v", secretSubstr, err)
	}
	if stringer, ok := err.(interface{ String() string }); ok {
		if strings.Contains(stringer.String(), secretSubstr) {
			t.Errorf("String() leaks offending value %q: %v", secretSubstr, stringer.String())
		}
	}
}

func TestParseS3Config_RestrictedInvalidBool(t *testing.T) {
	t.Parallel()

	invalidValues := []string{
		"yes",
		"1",
		"TRUE",
		"False",
	}

	for _, v := range invalidValues {
		v := v
		t.Run("rejected_"+v, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{"restricted": v})
			_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			assertInvalid(t, err, "s3_config_restricted_invalid_bool")
		})
	}
}

func TestParseS3Config_AllowedPrefixesDeduplicated(t *testing.T) {
	t.Parallel()
	opts := withOpts(validBase(), map[string]string{
		"allowed_prefixes": "a/,a/,b/",
	})
	cfg, err := ParseS3Config(core.ConnectionConfig{Options: opts})
	assertOK(t, err)
	if len(cfg.AllowedPrefixes) != 2 {
		t.Fatalf("AllowedPrefixes length = %d, want 2 (got %v)", len(cfg.AllowedPrefixes), cfg.AllowedPrefixes)
	}
	if cfg.AllowedPrefixes[0] != "a/" {
		t.Errorf("AllowedPrefixes[0] = %q, want %q", cfg.AllowedPrefixes[0], "a/")
	}
	if cfg.AllowedPrefixes[1] != "b/" {
		t.Errorf("AllowedPrefixes[1] = %q, want %q", cfg.AllowedPrefixes[1], "b/")
	}
}

func TestParseS3Config_PrefixPercentTraversal(t *testing.T) {
	t.Parallel()

	traversalInputs := []struct {
		name  string
		input string
	}{
		{name: "full_upper", input: "a/%2E%2E/b"},
		{name: "full_lower", input: "a/%2e%2e/b"},
		{name: "mixed_upper_dot", input: "a/%2E./b"},
		{name: "dot_mixed_lower", input: "a/.%2e/b"},
		{name: "root_upper", input: "%2e%2e/"},
		{name: "root_secrets", input: "%2E%2E/secrets/"},
	}

	for _, tc := range traversalInputs {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{
				"allowed_prefixes": tc.input,
			})
			_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			assertInvalid(t, err, "s3_config_prefix_traversal")
		})
	}

	doubleEncodedInputs := []struct {
		name  string
		input string
	}{
		{name: "double_encoded", input: "a/%252E%252E/b"},
	}

	for _, tc := range doubleEncodedInputs {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := withOpts(validBase(), map[string]string{
				"allowed_prefixes": tc.input,
			})
			_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
			assertInvalid(t, err, "s3_config_prefix_invalid")
		})
	}

	t.Run("malformed_percent_invalid", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{
			"allowed_prefixes": "a/%ZZ/b",
		})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_prefix_invalid")
	})

	t.Run("null_byte_encoded_invalid", func(t *testing.T) {
		t.Parallel()
		opts := withOpts(validBase(), map[string]string{
			"allowed_prefixes": "a/%00/b",
		})
		_, err := ParseS3Config(core.ConnectionConfig{Options: opts})
		assertInvalid(t, err, "s3_config_prefix_invalid")
	})
}

func TestParseS3Config_StableTokenForAllRejects(t *testing.T) {
	t.Parallel()

	tokenRe := regexp.MustCompile(`^s3_config_[a-z_]+$`)

	rejectCases := []struct {
		name string
		opts map[string]string
	}{
		{
			name: "region_required",
			opts: withOpts(validBase(), map[string]string{"region": del}),
		},
		{
			name: "auth_unknown",
			opts: withOpts(validBase(), map[string]string{"auth": "bogus"}),
		},
		{
			name: "static_secret_required",
			opts: withOpts(validBase(), map[string]string{
				"auth":       "static",
				"secret_ref": del,
			}),
		},
		{
			name: "assume_role_arn_required",
			opts: withOpts(validBase(), map[string]string{
				"auth":     "assume_role",
				"role_arn": del,
			}),
		},
		{
			name: "buckets_required",
			opts: withOpts(validBase(), map[string]string{"buckets": del}),
		},
		{
			name: "prefixes_required",
			opts: withOpts(validBase(), map[string]string{"allowed_prefixes": del}),
		},
		{
			name: "prefix_invalid_leading_slash",
			opts: withOpts(validBase(), map[string]string{"allowed_prefixes": "/bad/"}),
		},
		{
			name: "prefix_traversal",
			opts: withOpts(validBase(), map[string]string{"allowed_prefixes": "a/../b"}),
		},
		{
			name: "prefix_empty",
			opts: withOpts(validBase(), map[string]string{"allowed_prefixes": "data/,,logs/"}),
		},
		{
			name: "sse_unknown",
			opts: withOpts(validBase(), map[string]string{"sse_mode": "aes256"}),
		},
		{
			name: "restricted_requires_kms",
			opts: withOpts(validBase(), map[string]string{
				"restricted": "true",
				"sse_mode":   "sse-s3",
			}),
		},
		{
			name: "max_list_invalid",
			opts: withOpts(validBase(), map[string]string{"max_list": "0"}),
		},
		{
			name: "max_list_over_hard_cap",
			opts: withOpts(validBase(), map[string]string{"max_list": "10001"}),
		},
		{
			name: "max_list_parse",
			opts: withOpts(validBase(), map[string]string{"max_list": "abc"}),
		},
		{
			name: "stream_threshold_below_min",
			opts: withOpts(validBase(), map[string]string{"stream_threshold": "0"}),
		},
		{
			name: "statement_timeout_invalid",
			opts: withOpts(validBase(), map[string]string{"statement_timeout": "0"}),
		},
		{
			name: "max_in_flight_invalid",
			opts: withOpts(validBase(), map[string]string{"max_in_flight": "0"}),
		},
	}

	for _, tc := range rejectCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseS3Config(core.ConnectionConfig{Options: tc.opts})
			if err == nil {
				t.Fatalf("expected error for case %q, got nil", tc.name)
			}
			var ce *core.Error
			if !errors.As(err, &ce) {
				t.Fatalf("want *core.Error, got %T (%v)", err, err)
			}
			if !tokenRe.MatchString(ce.Message) {
				t.Errorf("Message = %q, does not match ^s3_config_[a-z_]+$", ce.Message)
			}
		})
	}
}
