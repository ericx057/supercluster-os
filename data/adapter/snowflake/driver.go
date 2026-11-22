package snowflake

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type AuthStrategy int

const (
	AuthKeyPair AuthStrategy = iota + 1
	AuthOAuth
	AuthPassword
)

func (a AuthStrategy) String() string {
	switch a {
	case AuthKeyPair:
		return "key_pair"
	case AuthOAuth:
		return "oauth"
	case AuthPassword:
		return "password"
	default:
		return fmt.Sprintf("unknown(%d)", int(a))
	}
}

func AuthStrategyFromString(s string) (AuthStrategy, error) {
	switch s {
	case "":
		return 0, fmt.Errorf("snowflake: empty auth strategy")
	case "key_pair":
		return AuthKeyPair, nil
	case "oauth":
		return AuthOAuth, nil
	case "password":
		return AuthPassword, nil
	default:
		return 0, fmt.Errorf("snowflake: unknown auth strategy %q", s)
	}
}

type JobHandle struct {
	QueryID string
}

func (h JobHandle) ID() string { return h.QueryID }

func (h JobHandle) Source() string { return "snowflake" }

func (h JobHandle) IsZero() bool { return h.QueryID == "" }

type SubmitRequest struct {
	SQL        string
	Parameters []core.Parameter
	Warehouse  string
	Role       string
	Database   string
	Schema     string
	Deadline   time.Time
}

type SubmitResponse struct {
	Handle           JobHandle
	WarehouseName    string
	WarehouseResumed bool
}

type CreditsEstimate struct {
	CreditsApprox float64
}

type Driver interface {
	SubmitJob(ctx context.Context, req SubmitRequest) (SubmitResponse, error)
	PollJob(ctx context.Context, h JobHandle) (base.JobState, error)
	CancelJob(ctx context.Context, h JobHandle) error
	EstimateCredits(ctx context.Context, req SubmitRequest) (CreditsEstimate, error)
	FetchChunk(ctx context.Context, h JobHandle, cursor string) (base.Chunk, error)
}

func assertJobHandle(h base.JobHandle) (JobHandle, error) {
	jh, ok := h.(JobHandle)
	if !ok {
		return JobHandle{}, fmt.Errorf("snowflake: foreign job handle %T", h)
	}
	return jh, nil
}

// normalizeSFValue types the SDK's string-encoded scalars by column type:
// integral FIXED to int64, REAL to float64, BOOLEAN to bool. Decimals stay exact strings.
func normalizeSFValue(dbType string, scale int64, v any) any {
	str, ok := v.(string)
	if !ok {
		return v
	}
	switch {
	case dbType == "FIXED" && scale == 0:
		if n, err := strconv.ParseInt(str, 10, 64); err == nil {
			return n
		}
	case dbType == "REAL":
		if f, err := strconv.ParseFloat(str, 64); err == nil {
			return f
		}
	case dbType == "BOOLEAN":
		if b, err := strconv.ParseBool(str); err == nil {
			return b
		}
	}
	return v
}
