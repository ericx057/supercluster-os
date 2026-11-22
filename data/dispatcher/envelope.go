package dispatcher

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Op int

const (
	OpUnspecified Op = iota
	OpQuery
	OpMutate
)

func (o Op) String() string {
	switch o {
	case OpQuery:
		return "query"
	case OpMutate:
		return "mutate"
	default:
		return "unspecified"
	}
}

type Request struct {
	Op             Op             `json:"op"`
	Tenant         string         `json:"tenant"`
	Principal      string         `json:"principal"`
	SourceID       string         `json:"source_id"`
	IdempotencyKey string         `json:"idempotency_key,omitempty"`
	Query          *core.Query    `json:"query,omitempty"`
	Mutation       *core.Mutation `json:"mutation,omitempty"`
	Deadline       time.Duration  `json:"deadline"`
	PolicyVersion  int64          `json:"policy_version"`
}

func (r Request) Validate() error {
	if strings.TrimSpace(r.Tenant) == "" {
		return core.New(core.INVALID_QUERY, "tenant_required")
	}
	if strings.TrimSpace(r.Principal) == "" {
		return core.New(core.INVALID_QUERY, "principal_required")
	}
	if strings.TrimSpace(r.SourceID) == "" {
		return core.New(core.INVALID_QUERY, "source_required")
	}
	switch r.Op {
	case OpQuery:
		if r.Query == nil {
			return core.New(core.INVALID_QUERY, "query_required")
		}
		if r.Mutation != nil {
			return core.New(core.INVALID_QUERY, "mutation_set_on_query")
		}
		if r.Query.Filter.Root.Op == core.FilterOpUnspecified {
			return core.New(core.INVALID_QUERY, "filter_op_required")
		}
		return nil
	case OpMutate:
		if r.Mutation == nil {
			return core.New(core.INVALID_QUERY, "mutation_required")
		}
		if r.Query != nil {
			return core.New(core.INVALID_QUERY, "query_set_on_mutate")
		}
		if r.Mutation.Verb == core.MutationVerbUnspecified {
			return core.New(core.INVALID_QUERY, "mutation_verb_required")
		}
		return nil
	default:
		return core.New(core.INVALID_QUERY, "op_required")
	}
}

func (r Request) Hash() string {
	var payload any
	switch r.Op {
	case OpQuery:
		payload = r.Query
	case OpMutate:
		payload = r.Mutation
	default:
		payload = struct{}{}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		b = nil
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (r Request) Target() string {
	switch r.Op {
	case OpQuery:
		if r.Query != nil {
			return r.Query.Target
		}
	case OpMutate:
		if r.Mutation != nil {
			return r.Mutation.Target
		}
	}
	return ""
}

func (r Request) OperationName() string {
	switch r.Op {
	case OpQuery:
		if r.Query != nil && r.Query.Operation != core.OperationUnspecified {
			return r.Query.Operation.String()
		}
		return "query"
	case OpMutate:
		if r.Mutation != nil && r.Mutation.Verb != core.MutationVerbUnspecified {
			return r.Mutation.Verb.String()
		}
		return "mutate"
	default:
		return "unspecified"
	}
}
