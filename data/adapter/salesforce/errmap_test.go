package salesforce

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestErrMap_FromStatus(t *testing.T) {
	m := NewErrMap()
	cases := map[int]core.ErrorCode{
		0:   core.INTERNAL_ERROR,
		200: core.OK,
		204: core.OK,
		401: core.PERMISSION_DENIED,
		403: core.PERMISSION_DENIED,
		408: core.QUERY_TIMEOUT,
		429: core.RATE_LIMITED,
		400: core.INVALID_QUERY,
		404: core.INVALID_QUERY,
		500: core.SOURCE_UNAVAILABLE,
		503: core.SOURCE_UNAVAILABLE,
		-1:  core.INTERNAL_ERROR,
	}
	for s, want := range cases {
		if got := m.FromStatus(s); got != want {
			t.Errorf("FromStatus(%d)=%v want %v", s, got, want)
		}
	}
}

func TestErrMap_FromStatusWithBody(t *testing.T) {
	m := NewErrMap()
	if e := m.FromStatusWithBody(200, []byte("x")); e != nil {
		t.Fatalf("200 should map to nil, got %v", e)
	}
	e := m.FromStatusWithBody(404, []byte("secret-payload"))
	if e == nil || e.Code != core.INVALID_QUERY {
		t.Fatalf("404 -> %v", e)
	}
	if strings.Contains(e.Error(), "secret-payload") {
		t.Fatal("error surface leaked response body")
	}
}

func TestErrMap_FromTransport(t *testing.T) {
	m := NewErrMap()
	if e := m.FromTransport(nil); e != nil {
		t.Fatal("nil -> nil")
	}
	if e := m.FromTransport(context.Canceled); e.Code != core.QUERY_TIMEOUT {
		t.Fatalf("canceled -> %v", e)
	}
	if e := m.FromTransport(context.DeadlineExceeded); e.Code != core.QUERY_TIMEOUT {
		t.Fatalf("deadline -> %v", e)
	}
	if e := m.FromTransport(errors.New("boom")); e.Code != core.SOURCE_UNAVAILABLE {
		t.Fatalf("other -> %v", e)
	}
}
