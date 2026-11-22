package snowflake

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type fakeSnowflakeError struct {
	number   int
	sqlstate string
	msg      string
}

func (e *fakeSnowflakeError) Error() string             { return e.msg }
func (e *fakeSnowflakeError) SnowflakeNumber() int      { return e.number }
func (e *fakeSnowflakeError) SnowflakeSQLState() string { return e.sqlstate }

func TestTranslate_NilReturnsNil(t *testing.T) {
	if got := Translate(nil); got != nil {
		t.Fatalf("Translate(nil) = %v, want nil", got)
	}
}

func TestTranslate_ContextDeadline(t *testing.T) {
	got := Translate(context.DeadlineExceeded)
	var ce *core.Error
	if !errors.As(got, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("got %v, want QUERY_TIMEOUT", got)
	}
}

func TestTranslate_ContextCanceled(t *testing.T) {
	got := Translate(context.Canceled)
	var ce *core.Error
	if !errors.As(got, &ce) || ce.Code != core.CONTEXT_CANCELED {
		t.Fatalf("got %v, want CONTEXT_CANCELED", got)
	}
}

func TestTranslate_WrappedContextDeadline(t *testing.T) {
	wrapped := fmt.Errorf("driver: %w", context.DeadlineExceeded)
	got := Translate(wrapped)
	var ce *core.Error
	if !errors.As(got, &ce) || ce.Code != core.QUERY_TIMEOUT {
		t.Fatalf("got %v, want QUERY_TIMEOUT", got)
	}
}

func TestTranslate_SnowflakeSQLState(t *testing.T) {
	cases := []struct {
		state string
		want  core.ErrorCode
	}{
		{"28000", core.PERMISSION_DENIED},
		{"28001", core.PERMISSION_DENIED},
		{"22000", core.INVALID_QUERY},
		{"42000", core.INVALID_QUERY},
		{"42S02", core.SCHEMA_NOT_FOUND},
		{"57014", core.CONTEXT_CANCELED},
	}
	for _, tc := range cases {
		t.Run(tc.state, func(t *testing.T) {
			err := &fakeSnowflakeError{sqlstate: tc.state, msg: "x"}
			got := Translate(err)
			var ce *core.Error
			if !errors.As(got, &ce) || ce.Code != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTranslate_SnowflakeNumber(t *testing.T) {
	cases := []struct {
		number int
		want   core.ErrorCode
	}{
		{604, core.QUERY_TIMEOUT},
		{2003, core.SCHEMA_NOT_FOUND},
		{606, core.SOURCE_UNAVAILABLE},
		{390100, core.PERMISSION_DENIED},
		{390114, core.PERMISSION_DENIED},
		{390143, core.PERMISSION_DENIED},
		{100078, core.RATE_LIMITED},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("number_%d", tc.number), func(t *testing.T) {
			err := &fakeSnowflakeError{number: tc.number, msg: "x"}
			got := Translate(err)
			var ce *core.Error
			if !errors.As(got, &ce) || ce.Code != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTranslate_UnknownSnowflakeError(t *testing.T) {
	err := &fakeSnowflakeError{number: 1, sqlstate: "Z9999", msg: "x"}
	got := Translate(err)
	var ce *core.Error
	if !errors.As(got, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("got %v, want INTERNAL_ERROR", got)
	}
}

func TestTranslate_GenericError(t *testing.T) {
	got := Translate(errors.New("boom"))
	var ce *core.Error
	if !errors.As(got, &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("got %v, want INTERNAL_ERROR", got)
	}
}

func TestTranslate_StaticMessagesNeverEmbedCause(t *testing.T) {
	cause := errors.New("sensitive_row_data_42")
	out := Translate(cause)
	var ce *core.Error
	if !errors.As(out, &ce) {
		t.Fatalf("not a *core.Error")
	}
	if contains(ce.Message, "sensitive_row_data_42") {
		t.Fatalf("cause leaked into static message %q", ce.Message)
	}
}

func TestSQLStateTakesPrecedenceOverNumber(t *testing.T) {
	err := &fakeSnowflakeError{number: 604, sqlstate: "28000"}
	got := Translate(err)
	var ce *core.Error
	if !errors.As(got, &ce) || ce.Code != core.PERMISSION_DENIED {
		t.Fatalf("got %v, want PERMISSION_DENIED", got)
	}
}
