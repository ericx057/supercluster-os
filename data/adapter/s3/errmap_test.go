package s3

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrMap_NilError_NilResult(t *testing.T) {
	m := NewErrMap()
	if got := m.Wrap(nil); got != nil {
		t.Fatalf("Wrap(nil): want nil, got %v", got)
	}
	if got := m.CodeOf(nil); got != core.OK {
		t.Fatalf("CodeOf(nil): want OK, got %s", got)
	}
}

func TestErrMap_UnknownError_INTERNAL_ERROR(t *testing.T) {
	m := NewErrMap()
	err := errors.New("some completely unknown error")
	got := m.Wrap(err)
	if got == nil {
		t.Fatal("Wrap(unknown): want non-nil, got nil")
	}
	if got.Code != core.INTERNAL_ERROR {
		t.Fatalf("Wrap(unknown): want INTERNAL_ERROR, got %s", got.Code)
	}
}

func TestErrMap_SentinelClassification(t *testing.T) {
	rows := []struct {
		name     string
		sentinel error
		want     core.ErrorCode
	}{
		{"ErrNoSuchKey", ErrNoSuchKey, core.SCHEMA_OBJECT_GONE},
		{"ErrNoSuchBucket", ErrNoSuchBucket, core.SCHEMA_OBJECT_GONE},
		{"ErrAccessDenied", ErrAccessDenied, core.PERMISSION_DENIED},
		{"ErrSignatureMismatch", ErrSignatureMismatch, core.PERMISSION_DENIED},
		{"ErrInvalidAccessKeyId", ErrInvalidAccessKeyId, core.PERMISSION_DENIED},
		{"ErrObjectLockRetained", ErrObjectLockRetained, core.PERMISSION_DENIED},
		{"ErrSlowDown", ErrSlowDown, core.RATE_LIMITED},
		{"ErrPreconditionFailed", ErrPreconditionFailed, core.INVALID_QUERY},
		{"ErrEntityTooLarge", ErrEntityTooLarge, core.RESULT_TOO_LARGE},
		{"ErrRequestTimeTooSkewed", ErrRequestTimeTooSkewed, core.INTERNAL_ERROR},
		{"ErrInternalError", ErrInternalError, core.SOURCE_UNAVAILABLE},
	}

	m := NewErrMap()
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if got := m.CodeOf(r.sentinel); got != r.want {
				t.Errorf("CodeOf: want %s, got %s", r.want, got)
			}

			wrapped := m.Wrap(r.sentinel)
			if wrapped == nil {
				t.Fatal("Wrap: want non-nil, got nil")
			}
			if wrapped.Code != r.want {
				t.Errorf("Wrap.Code: want %s, got %s", r.want, wrapped.Code)
			}

			if !errors.Is(wrapped, r.sentinel) {
				t.Errorf("errors.Is(wrapped, sentinel): want true, got false")
			}
		})
	}
}

func TestErrMap_StringSuffixClassification(t *testing.T) {
	rows := []struct {
		name   string
		suffix string
		want   core.ErrorCode
	}{
		{"nosuchkey", "nosuchkey", core.SCHEMA_OBJECT_GONE},
		{"nosuchbucket", "nosuchbucket", core.SCHEMA_OBJECT_GONE},
		{"accessdenied", "accessdenied", core.PERMISSION_DENIED},
		{"signaturedoesnotmatch", "signaturedoesnotmatch", core.PERMISSION_DENIED},
		{"invalidaccesskeyid", "invalidaccesskeyid", core.PERMISSION_DENIED},
		{"slowdown", "slowdown", core.RATE_LIMITED},
		{"requesttimeout", "requesttimeout", core.RATE_LIMITED},
		{"serviceunavailable", "serviceunavailable", core.SOURCE_UNAVAILABLE},
		{"internalerror", "internalerror", core.SOURCE_UNAVAILABLE},
		{"preconditionfailed", "preconditionfailed", core.INVALID_QUERY},
		{"invalidargument", "invalidargument", core.INVALID_QUERY},
		{"entitytoolarge", "entitytoolarge", core.RESULT_TOO_LARGE},
		{"bucketalreadyownedbyyou", "bucketalreadyownedbyyou", core.INVALID_QUERY},
		{"requesttimetooskewed", "requesttimetooskewed", core.INTERNAL_ERROR},
	}

	m := NewErrMap()
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			lowerErr := errors.New("S3: " + r.suffix + " (request id abc)")
			if got := m.CodeOf(lowerErr); got != r.want {
				t.Errorf("CodeOf(lower): want %s, got %s", r.want, got)
			}

			mixed := toMixedCase(r.suffix)
			mixedErr := errors.New("S3: " + mixed + " (request id abc)")
			if got := m.CodeOf(mixedErr); got != r.want {
				t.Errorf("CodeOf(mixed-case %q): want %s, got %s", mixed, r.want, got)
			}
		})
	}
}

func toMixedCase(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

func TestErrMap_PreservesCause_ForErrorsIs(t *testing.T) {
	m := NewErrMap()
	wrapped := m.Wrap(ErrAccessDenied)
	if wrapped == nil {
		t.Fatal("Wrap(ErrAccessDenied): want non-nil, got nil")
	}
	if !errors.Is(wrapped, ErrAccessDenied) {
		t.Fatal("errors.Is(wrapped, ErrAccessDenied): want true, got false")
	}
}

func TestErrMap_NoValueLeakInSurface(t *testing.T) {
	m := NewErrMap()
	raw := errors.New("S3: NoSuchKey: secret-bucket/secret-key")
	wrapped := m.Wrap(raw)
	if wrapped == nil {
		t.Fatal("Wrap: want non-nil, got nil")
	}

	surface := wrapped.Error()
	if strings.Contains(surface, "secret-bucket") {
		t.Errorf("Error() contains sensitive bucket name: %q", surface)
	}
	if strings.Contains(surface, "secret-key") {
		t.Errorf("Error() contains sensitive key name: %q", surface)
	}

	str := wrapped.String()
	if strings.Contains(str, "secret-bucket") {
		t.Errorf("String() contains sensitive bucket name: %q", str)
	}
	if strings.Contains(str, "secret-key") {
		t.Errorf("String() contains sensitive key name: %q", str)
	}

	b, err := json.Marshal(wrapped)
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	jsonStr := string(b)
	if strings.Contains(jsonStr, "secret-bucket") {
		t.Errorf("MarshalJSON contains sensitive bucket name: %q", jsonStr)
	}
	if strings.Contains(jsonStr, "secret-key") {
		t.Errorf("MarshalJSON contains sensitive key name: %q", jsonStr)
	}
}

func TestErrMap_SentinelTakesPrecedenceOverSuffix(t *testing.T) {
	conflict := &conflictingError{cause: ErrNoSuchKey}
	if !errors.Is(conflict, ErrNoSuchKey) {
		t.Fatal("conflictingError must satisfy errors.Is(ErrNoSuchKey)")
	}
	if !strings.Contains(strings.ToLower(conflict.Error()), "accessdenied") {
		t.Fatal("conflictingError.Error() must contain 'accessdenied'")
	}

	m := NewErrMap()
	got := m.CodeOf(conflict)
	if got != core.SCHEMA_OBJECT_GONE {
		t.Errorf("CodeOf: want SCHEMA_OBJECT_GONE (sentinel wins), got %s", got)
	}
}

type conflictingError struct {
	cause error
}

func (c *conflictingError) Error() string { return "S3: AccessDenied wrapped" }
func (c *conflictingError) Unwrap() error { return c.cause }
