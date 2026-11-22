package bigquery_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
)

func TestAuthStrategyString(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   bigquery.AuthStrategy
		want string
	}{
		{"workload_identity", bigquery.AuthWorkloadIdentity, "workload_identity"},
		{"adc", bigquery.AuthADC, "adc"},
		{"service_account_json", bigquery.AuthServiceAccountJSON, "service_account_json"},
		{"unknown_zero", bigquery.AuthStrategy(0), "unknown(0)"},
		{"unknown_neg", bigquery.AuthStrategy(-7), "unknown(-7)"},
		{"unknown_large", bigquery.AuthStrategy(99), "unknown(99)"},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.String(); got != tc.want {
				t.Fatalf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAuthStrategyFromString(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		in          string
		want        bigquery.AuthStrategy
		wantErr     bool
		errContains []string
	}{
		{
			name: "workload_identity",
			in:   "workload_identity",
			want: bigquery.AuthWorkloadIdentity,
		},
		{
			name: "adc",
			in:   "adc",
			want: bigquery.AuthADC,
		},
		{
			name: "service_account_json",
			in:   "service_account_json",
			want: bigquery.AuthServiceAccountJSON,
		},
		{
			name:        "empty_input",
			in:          "",
			wantErr:     true,
			errContains: []string{"empty"},
		},
		{
			name:        "unknown_value",
			in:          "foo",
			wantErr:     true,
			errContains: []string{"unknown", "foo"},
		},
		{
			name:        "unknown_case_sensitive",
			in:          "Workload_Identity",
			wantErr:     true,
			errContains: []string{"unknown", "Workload_Identity"},
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := bigquery.AuthStrategyFromString(tc.in)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("AuthStrategyFromString(%q): want error, got nil (val=%v)", tc.in, got)
				}
				msg := err.Error()
				for _, sub := range tc.errContains {
					if !strings.Contains(msg, sub) {
						t.Errorf("error %q missing substring %q", msg, sub)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("AuthStrategyFromString(%q): unexpected error: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("AuthStrategyFromString(%q) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestAuthStrategyFromStringRoundTrip(t *testing.T) {
	t.Parallel()
	all := []bigquery.AuthStrategy{
		bigquery.AuthWorkloadIdentity,
		bigquery.AuthADC,
		bigquery.AuthServiceAccountJSON,
	}
	for _, a := range all {
		a := a
		t.Run(a.String(), func(t *testing.T) {
			t.Parallel()
			got, err := bigquery.AuthStrategyFromString(a.String())
			if err != nil {
				t.Fatalf("round-trip parse failed for %v: %v", a, err)
			}
			if got != a {
				t.Fatalf("round-trip mismatch: %v -> %q -> %v", a, a.String(), got)
			}
		})
	}
}

func TestAuthStrategyFromStringErrorsAreWrappable(t *testing.T) {
	t.Parallel()
	emptyErr, err := bigquery.AuthStrategyFromString("")
	if err == nil {
		t.Fatalf("expected error for empty input, got value %v", emptyErr)
	}
	wrappedEmpty := errors.New("ctx: " + err.Error())
	if wrappedEmpty == nil {
		t.Fatal("wrappedEmpty unexpectedly nil")
	}

	unknownVal, err := bigquery.AuthStrategyFromString("bogus")
	if err == nil {
		t.Fatalf("expected error for unknown input, got value %v", unknownVal)
	}
	if !strings.Contains(err.Error(), "bogus") {
		t.Errorf("unknown error %q should mention input", err.Error())
	}
}

func TestJobHandleRoundTrip(t *testing.T) {
	t.Parallel()
	h := bigquery.JobHandle{JobID: "j1", Project: "p", Location: "L"}
	if got := h.ID(); got != "j1" {
		t.Fatalf("ID() = %q, want %q", got, "j1")
	}
	if got := h.Source(); got != "bigquery" {
		t.Fatalf("Source() = %q, want %q", got, "bigquery")
	}
	if h.IsZero() {
		t.Fatalf("IsZero() = true for populated handle %+v", h)
	}
}

func TestJobHandleIsZero(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   bigquery.JobHandle
		want bool
	}{
		{"empty_struct", bigquery.JobHandle{}, true},
		{"only_project", bigquery.JobHandle{Project: "p"}, true},
		{"only_location", bigquery.JobHandle{Location: "L"}, true},
		{"only_project_and_location", bigquery.JobHandle{Project: "p", Location: "L"}, true},
		{"populated_job_id", bigquery.JobHandle{JobID: "j1"}, false},
		{"all_fields", bigquery.JobHandle{JobID: "j1", Project: "p", Location: "L"}, false},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.in.IsZero(); got != tc.want {
				t.Fatalf("IsZero(%+v) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestJobHandleSatisfiesBaseInterface(t *testing.T) {
	t.Parallel()
	var _ base.JobHandle = bigquery.JobHandle{}
}

type fakeDriver struct{}

func (fakeDriver) SubmitJob(_ context.Context, _ bigquery.SubmitRequest) (bigquery.JobHandle, error) {
	return bigquery.JobHandle{}, nil
}

func (fakeDriver) PollJob(_ context.Context, _ bigquery.JobHandle) (base.JobState, error) {
	return base.JobPending, nil
}

func (fakeDriver) CancelJob(_ context.Context, _ bigquery.JobHandle) error {
	return nil
}

func (fakeDriver) DryRun(_ context.Context, _ bigquery.SubmitRequest) (bigquery.DryRunResult, error) {
	return bigquery.DryRunResult{}, nil
}

func (fakeDriver) StreamingInsert(_ context.Context, _ bigquery.TableRef, _ []bigquery.Row) error {
	return nil
}

func (fakeDriver) FetchChunk(_ context.Context, _ bigquery.JobHandle, _ string) (base.Chunk, error) {
	return base.Chunk{}, nil
}

func (fakeDriver) Close() error { return nil }

func TestDriverInterfaceSatisfied(t *testing.T) {
	t.Parallel()
	var _ bigquery.Driver = (*fakeDriver)(nil)
}
