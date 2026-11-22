package base_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrMap_FirstMatchWins(t *testing.T) {
	t.Parallel()
	r := base.NewErrMap()
	r.Register(func(err error) (core.ErrorCode, bool) {
		var d *drivenError
		if errors.As(err, &d) && d.tag == "perm" {
			return core.PERMISSION_DENIED, true
		}
		return 0, false
	})
	r.Register(func(err error) (core.ErrorCode, bool) {
		return core.INVALID_QUERY, true
	})

	code := r.Translate(&drivenError{tag: "perm"})
	if code != core.PERMISSION_DENIED {
		t.Errorf("Translate = %s, want PERMISSION_DENIED", code)
	}
}

func TestErrMap_UnknownMapsToInternal(t *testing.T) {
	t.Parallel()
	r := base.NewErrMap()
	cause := errors.New("native: unknown thing")
	wrapped := r.WrapTranslate(cause)
	if wrapped == nil {
		t.Fatal("WrapTranslate returned nil")
	}
	if wrapped.Code != core.INTERNAL_ERROR {
		t.Errorf("code = %s, want INTERNAL_ERROR", wrapped.Code)
	}
	if !errors.Is(wrapped, cause) {
		t.Errorf("unwrap chain lost the cause")
	}
}

func TestErrMap_NilCauseReturnsNil(t *testing.T) {
	t.Parallel()
	r := base.NewErrMap()
	if got := r.WrapTranslate(nil); got != nil {
		t.Errorf("WrapTranslate(nil) = %v, want nil", got)
	}
}

func TestErrMap_PreservesCoreError(t *testing.T) {
	t.Parallel()
	r := base.NewErrMap()
	in := core.New(core.PERMISSION_DENIED, "msg")
	out := r.WrapTranslate(in)
	if out != in {
		t.Errorf("WrapTranslate(*core.Error) returned a different *Error")
	}
}

func TestErrMap_WrapTranslateDoesNotLeakCauseMessage(t *testing.T) {
	t.Parallel()
	r := base.NewErrMap()
	const secret = "row:alice"
	cause := errors.New(secret)
	out := r.WrapTranslate(cause)
	if strings.Contains(out.Error(), secret) {
		t.Errorf("Error() leaked native cause: %q", out.Error())
	}
}
