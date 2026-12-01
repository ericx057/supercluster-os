package audit

import (
	"context"
	"sync"
	"time"
)

// Topic names are wire-stable: consumers key off these strings.
// Payloads carry ids, counts and keyed digests only, never row content or predicate operands.
const (
	TopicDataIntent          = "data.intent"
	TopicDataResult          = "data.result"
	TopicDataDenied          = "data.denied"
	TopicSourceRegistered    = "source.registered"
	TopicSourceUpdated       = "source.updated"
	TopicSourceRemoved       = "source.removed"
	TopicRedactionKeyRotated = "redaction.key_rotated" // #nosec G101 -- audit topic name, not a credential
	TopicLineageLink         = "data.lineage_link"
	TopicCleanApply          = "data.clean_apply"
	TopicCleanJobAnchor      = "data.clean_job_anchor"
	TopicCleanJobSeal        = "data.clean_job_seal"
	TopicAgentQuarantine     = "agent.quarantine"
	TopicAgentEffect         = "agent.effect"
	TopicDataMovement        = "data.movement"
	TopicApprovalLifecycle   = "approval.lifecycle"
	TopicSandboxLifecycle    = "sandbox.lifecycle"
	TopicPolicyActivated     = "policy.activated"
)

type Envelope struct {
	Topic          string
	Tenant         string
	Payload        []byte
	WrappedDEK     []byte
	Timestamp      time.Time
	AgentID        string
	ParentWorkflow string
	ParentAgentID  string
	RootAgentID    string
	OwnerUserID    string
	Writer         string
	Seq            uint64
	Prev           []byte
	// MAC covers every field above; see canonicalizeEnvelope.
	MAC []byte
}

// Append must be safe for concurrent use and preserve submission order per tenant.
type ChainSink interface {
	Append(ctx context.Context, env Envelope) error
}

type InMemSink struct {
	mu   sync.Mutex
	envs []Envelope
}

func NewInMemSink() *InMemSink {
	return &InMemSink{}
}

func cloneEnvelope(env Envelope) Envelope {
	cp := env
	if env.Payload != nil {
		cp.Payload = append([]byte(nil), env.Payload...)
	}
	if env.WrappedDEK != nil {
		cp.WrappedDEK = append([]byte(nil), env.WrappedDEK...)
	}
	if env.Prev != nil {
		cp.Prev = append([]byte(nil), env.Prev...)
	}
	if env.MAC != nil {
		cp.MAC = append([]byte(nil), env.MAC...)
	}
	return cp
}

func (s *InMemSink) Append(_ context.Context, env Envelope) error {
	cp := cloneEnvelope(env)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.envs = append(s.envs, cp)
	return nil
}

func (s *InMemSink) All() []Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Envelope, len(s.envs))
	for i, e := range s.envs {
		out[i] = cloneEnvelope(e)
	}
	return out
}

func (s *InMemSink) ByTenant(t string) []Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Envelope, 0, len(s.envs))
	for _, e := range s.envs {
		if e.Tenant == t {
			out = append(out, cloneEnvelope(e))
		}
	}
	return out
}
