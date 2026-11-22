package registry

import (
	"errors"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestStateString(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   State
		want string
	}{
		{StateUnspecified, "unspecified"},
		{StateActive, "active"},
		{StateDisabled, "disabled"},
		{StateRemoved, "removed"},
		{State(99), "unspecified"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("State(%d).String() = %q want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestAuditLevelString(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   AuditLevel
		want string
	}{
		{AuditLevelUnspecified, "unspecified"},
		{AuditLevelStandard, "standard"},
		{AuditLevelDetailed, "detailed"},
		{AuditLevel(42), "unspecified"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("AuditLevel(%d).String() = %q want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestSensitivityString(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   Sensitivity
		want string
	}{
		{SensitivityUnspecified, "unspecified"},
		{SensitivityPublic, "public"},
		{SensitivityInternal, "internal"},
		{SensitivityRestricted, "restricted"},
		{Sensitivity(42), "unspecified"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.want, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("Sensitivity(%d).String() = %q want %q", tc.in, got, tc.want)
			}
		})
	}
}

func goodSource() Source {
	return Source{
		ID:          "src-1",
		Tenant:      "tenant-a",
		DisplayName: "Finance Postgres",
		AdapterID:   core.AdapterID("conformance-noop"),
		Endpoint:    "noop://finance",
		SecretRef:   "vault://prod/finance",
		AuditLevel:  AuditLevelStandard,
		Sensitivity: SensitivityInternal,
		Owner:       "team-finance",
		Region:      "us-east-1",
	}
}

func TestSourceValidate(t *testing.T) {
	t.Parallel()
	type tc struct {
		name    string
		mutate  func(s *Source)
		wantErr bool
	}
	cases := []tc{
		{
			name:    "happy_path",
			mutate:  func(_ *Source) {},
			wantErr: false,
		},
		{
			name:    "empty_id",
			mutate:  func(s *Source) { s.ID = "" },
			wantErr: true,
		},
		{
			name:    "empty_tenant",
			mutate:  func(s *Source) { s.Tenant = "" },
			wantErr: true,
		},
		{
			name:    "empty_adapter_id",
			mutate:  func(s *Source) { s.AdapterID = "" },
			wantErr: true,
		},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := goodSource()
			c.mutate(&s)
			err := s.Validate()
			if c.wantErr {
				if err == nil {
					t.Fatalf("Validate(%s): expected error, got nil", c.name)
				}
				var ce *core.Error
				if !errors.As(err, &ce) {
					t.Fatalf("Validate(%s): err type = %T want *core.Error", c.name, err)
				}
				if ce.Code != core.INVALID_QUERY {
					t.Fatalf("Validate(%s): code = %v want INVALID_QUERY", c.name, ce.Code)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate(%s): expected nil, got %v", c.name, err)
			}
		})
	}
}

func TestSourceTimeZeroDisabledAt(t *testing.T) {
	t.Parallel()
	s := Source{}
	if !s.DisabledAt.IsZero() {
		t.Fatalf("zero Source.DisabledAt = %v want IsZero()", s.DisabledAt)
	}
	if s.State != StateUnspecified {
		t.Fatalf("zero Source.State = %v want StateUnspecified", s.State)
	}
	var zero time.Time
	if !s.CreatedAt.Equal(zero) {
		t.Fatalf("zero Source.CreatedAt = %v want zero time", s.CreatedAt)
	}
	if !s.UpdatedAt.Equal(zero) {
		t.Fatalf("zero Source.UpdatedAt = %v want zero time", s.UpdatedAt)
	}
}
