package bigquery

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type AuthStrategy int

const (
	AuthWorkloadIdentity AuthStrategy = iota + 1
	AuthADC
	AuthServiceAccountJSON
)

func (a AuthStrategy) String() string {
	switch a {
	case AuthWorkloadIdentity:
		return "workload_identity"
	case AuthADC:
		return "adc"
	case AuthServiceAccountJSON:
		return "service_account_json"
	default:
		return fmt.Sprintf("unknown(%d)", int(a))
	}
}

var errEmptyAuthStrategy = errors.New("bigquery: empty auth strategy")

func AuthStrategyFromString(s string) (AuthStrategy, error) {
	switch s {
	case "":
		return 0, errEmptyAuthStrategy
	case "workload_identity":
		return AuthWorkloadIdentity, nil
	case "adc":
		return AuthADC, nil
	case "service_account_json":
		return AuthServiceAccountJSON, nil
	default:
		return 0, fmt.Errorf("bigquery: unknown auth strategy %q", s)
	}
}

type JobHandle struct {
	JobID    string
	Project  string
	Location string
}

func (h JobHandle) ID() string     { return h.JobID }
func (h JobHandle) Source() string { return "bigquery" }
func (h JobHandle) IsZero() bool   { return h.JobID == "" }

type DryRunResult struct {
	BytesProcessed int64
	CacheHit       bool
}

// An empty InsertID disables BigQuery-side deduplication for that row.
type Row struct {
	InsertID string
	Values   map[string]any
}

// The driver never infers Project or Dataset from ambient configuration.
type TableRef struct {
	Project string
	Dataset string
	Table   string
}

type SubmitRequest struct {
	SQL        string
	Project    string
	Dataset    string
	Labels     map[string]string
	Parameters []core.Parameter
	Deadline   time.Time
}

type Driver interface {
	SubmitJob(ctx context.Context, req SubmitRequest) (JobHandle, error)
	PollJob(ctx context.Context, h JobHandle) (base.JobState, error)
	CancelJob(ctx context.Context, h JobHandle) error
	DryRun(ctx context.Context, req SubmitRequest) (DryRunResult, error)
	StreamingInsert(ctx context.Context, table TableRef, rows []Row) error
	FetchChunk(ctx context.Context, h JobHandle, cursor string) (base.Chunk, error)
	Close() error
}

func assertJobHandle(h base.JobHandle) (JobHandle, error) {
	bh, ok := h.(JobHandle)
	if !ok {
		return JobHandle{}, fmt.Errorf("bigquery: foreign job handle %T", h)
	}
	return bh, nil
}
