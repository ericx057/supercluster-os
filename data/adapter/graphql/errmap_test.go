package graphql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrMap_FromStatus(t *testing.T) {
	m := NewErrMap()
	cases := []struct {
		name string
		in   int
		want core.ErrorCode
	}{
		{"zero is internal", 0, core.INTERNAL_ERROR},
		{"200 ok", 200, core.OK},
		{"201 ok", 201, core.OK},
		{"401 permission denied", 401, core.PERMISSION_DENIED},
		{"403 permission denied", 403, core.PERMISSION_DENIED},
		{"408 timeout", 408, core.QUERY_TIMEOUT},
		{"429 rate limited", 429, core.RATE_LIMITED},
		{"400 invalid", 400, core.INVALID_QUERY},
		{"404 invalid", 404, core.INVALID_QUERY},
		{"500 source unavailable", 500, core.SOURCE_UNAVAILABLE},
		{"503 source unavailable", 503, core.SOURCE_UNAVAILABLE},
		{"999 unknown is internal", 999, core.INTERNAL_ERROR},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := m.FromStatus(tc.in); got != tc.want {
				t.Fatalf("FromStatus(%d) = %v want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestErrMap_FromStatusWithBody_NoErrors(t *testing.T) {
	m := NewErrMap()
	cases := []struct {
		name string
		body []byte
	}{
		{"empty body", nil},
		{"no errors key", []byte(`{"data":{"hello":"world"}}`)},
		{"empty errors array", []byte(`{"errors":[]}`)},
		{"malformed json", []byte(`{not-json`)},
		{"errors not array", []byte(`{"errors":"oops"}`)},
		{"errors is object", []byte(`{"errors":{"message":"nope"}}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := m.FromStatusWithBody(200, tc.body); got != nil {
				t.Fatalf("FromStatusWithBody(200,%s) = %v want nil", tc.body, got)
			}
		})
	}
}

func TestErrMap_FromStatusWithBody_GraphqlErrors(t *testing.T) {
	m := NewErrMap()
	cases := []struct {
		name      string
		body      []byte
		wantCount int
	}{
		{"single error", []byte(`{"errors":[{"message":"oops"}]}`), 1},
		{"three errors", []byte(`{"errors":[{},{},{}]}`), 3},
		{"data plus errors", []byte(`{"data":{"x":1},"errors":[{"message":"warn"}]}`), 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := m.FromStatusWithBody(200, tc.body)
			if got == nil {
				t.Fatal("want non-nil *core.Error, got nil")
			}
			if got.Code != core.INVALID_QUERY {
				t.Fatalf("Code = %v want INVALID_QUERY", got.Code)
			}
			if !strings.Contains(got.Error(), "graphql_response_errors") {
				t.Fatalf("Error()=%q does not contain token graphql_response_errors", got.Error())
			}
			if len(got.FieldKeys) != 1 || got.FieldKeys[0] != "error_count" {
				t.Fatalf("FieldKeys=%v want [error_count]", got.FieldKeys)
			}
			_ = tc.wantCount
		})
	}
}

func TestErrMap_FromStatusWithBody_NonOK(t *testing.T) {
	m := NewErrMap()
	cases := []struct {
		name   string
		status int
		want   core.ErrorCode
		token  string
	}{
		{"401", 401, core.PERMISSION_DENIED, "graphql_http_status_401"},
		{"500", 500, core.SOURCE_UNAVAILABLE, "graphql_http_status_500"},
		{"408", 408, core.QUERY_TIMEOUT, "graphql_http_status_408"},
		{"429", 429, core.RATE_LIMITED, "graphql_http_status_429"},
		{"400", 400, core.INVALID_QUERY, "graphql_http_status_400"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := m.FromStatusWithBody(tc.status, []byte(`{"any":"body"}`))
			if got == nil {
				t.Fatal("want non-nil error")
			}
			if got.Code != tc.want {
				t.Fatalf("Code=%v want %v", got.Code, tc.want)
			}
			if !strings.Contains(got.Error(), tc.token) {
				t.Fatalf("Error()=%q does not contain token %q", got.Error(), tc.token)
			}
		})
	}
}

func TestErrMap_FromStatusWithBody_BodyNotLeaked(t *testing.T) {
	m := NewErrMap()
	const sentinel = "SECRET-MARKER-NOT-EXPECTED"
	body := []byte(`{"errors":[{"message":"` + sentinel + `","path":["` + sentinel + `"]}]}`)
	got := m.FromStatusWithBody(200, body)
	if got == nil {
		t.Fatal("want non-nil *core.Error")
	}
	rendered := got.Error()
	if !strings.Contains(rendered, "graphql_response_errors") {
		t.Fatalf("Error()=%q missing graphql_response_errors", rendered)
	}
	if strings.Contains(rendered, sentinel) {
		t.Fatalf("Error()=%q leaks body sentinel %q", rendered, sentinel)
	}
}

func TestErrMap_FromStatusWithBody_NonOKBodyNotLeaked(t *testing.T) {
	m := NewErrMap()
	const sentinel = "SECRET-MARKER-NOT-EXPECTED"
	body := []byte(`{"errors":[{"message":"` + sentinel + `"}]}`)
	got := m.FromStatusWithBody(500, body)
	if got == nil {
		t.Fatal("want non-nil *core.Error on 500")
	}
	if strings.Contains(got.Error(), sentinel) {
		t.Fatalf("Error()=%q leaks body sentinel %q", got.Error(), sentinel)
	}
}

func TestErrMap_FromStatusWithBody_FieldAttachment(t *testing.T) {
	m := NewErrMap()
	got := m.FromStatusWithBody(200, []byte(`{"errors":[{},{}]}`))
	if got == nil {
		t.Fatal("want non-nil error")
	}
	if len(got.FieldKeys) != 1 {
		t.Fatalf("FieldKeys=%v want exactly one key", got.FieldKeys)
	}
	if got.FieldKeys[0] != "error_count" {
		t.Fatalf("FieldKeys[0]=%q want error_count", got.FieldKeys[0])
	}
}

func TestErrMap_FromTransport(t *testing.T) {
	m := NewErrMap()
	t.Run("nil returns nil", func(t *testing.T) {
		if got := m.FromTransport(nil); got != nil {
			t.Fatalf("FromTransport(nil)=%v want nil", got)
		}
	})
	t.Run("canceled is timeout", func(t *testing.T) {
		got := m.FromTransport(context.Canceled)
		if got == nil || got.Code != core.QUERY_TIMEOUT {
			t.Fatalf("got %v want QUERY_TIMEOUT", got)
		}
	})
	t.Run("deadline exceeded is timeout", func(t *testing.T) {
		got := m.FromTransport(context.DeadlineExceeded)
		if got == nil || got.Code != core.QUERY_TIMEOUT {
			t.Fatalf("got %v want QUERY_TIMEOUT", got)
		}
	})
	t.Run("generic error is source unavailable", func(t *testing.T) {
		got := m.FromTransport(errors.New("io: closed"))
		if got == nil || got.Code != core.SOURCE_UNAVAILABLE {
			t.Fatalf("got %v want SOURCE_UNAVAILABLE", got)
		}
	})
	t.Run("wrapped canceled is timeout", func(t *testing.T) {
		wrapped := fmt.Errorf("wrap: %w", context.Canceled)
		got := m.FromTransport(wrapped)
		if got == nil || got.Code != core.QUERY_TIMEOUT {
			t.Fatalf("got %v want QUERY_TIMEOUT", got)
		}
	})
	t.Run("wrapped deadline is timeout", func(t *testing.T) {
		wrapped := fmt.Errorf("wrap: %w", context.DeadlineExceeded)
		got := m.FromTransport(wrapped)
		if got == nil || got.Code != core.QUERY_TIMEOUT {
			t.Fatalf("got %v want QUERY_TIMEOUT", got)
		}
	})
}
