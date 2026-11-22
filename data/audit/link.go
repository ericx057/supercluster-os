package audit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
)

// LinkedSink chains each (Tenant, Writer) pair: Seq counts from 0 and Prev is the
// previous record's MAC, both covered by the re-computed MAC.
type LinkedSink struct {
	inner  ChainSink
	signer *HMACEnvelopeSigner
	writer string

	mu    sync.Mutex
	heads map[string]chainHead
}

type chainHead struct {
	next uint64
	mac  []byte
}

// writer must be unique per process boot.
func NewLinkedSink(inner ChainSink, signer *HMACEnvelopeSigner, writer string) *LinkedSink {
	if inner == nil || signer == nil || writer == "" {
		panic("audit: NewLinkedSink requires inner, signer and writer")
	}
	return &LinkedSink{inner: inner, signer: signer, writer: writer, heads: map[string]chainHead{}}
}

// The head advances only past a durable record: env's own, or an occupied slot
// holding this writer's verified next link (an ambiguous earlier write).
func (s *LinkedSink) Append(ctx context.Context, env Envelope) error {
	if env.Writer != "" {
		return errors.New("audit: envelope is already linked")
	}
	if err := s.signer.Verify(env); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		h := s.heads[env.Tenant]
		env.Writer, env.Seq, env.Prev = s.writer, h.next, h.mac
		mac, err := s.signer.Sign(env)
		if err != nil {
			return fmt.Errorf("audit: link sign: %w", err)
		}
		env.MAC = mac
		err = s.inner.Append(ctx, env)
		if err == nil {
			s.heads[env.Tenant] = chainHead{next: h.next + 1, mac: mac}
			return nil
		}
		occupant := s.ownOccupant(err)
		if occupant == nil {
			return err
		}
		s.heads[occupant.Tenant] = chainHead{next: occupant.Seq + 1, mac: occupant.MAC}
		if bytes.Equal(occupant.MAC, mac) {
			return nil
		}
	}
}

func (s *LinkedSink) ownOccupant(err error) *Envelope {
	var oe *OccupiedError
	if !errors.As(err, &oe) || oe.Occupant == nil {
		return nil
	}
	o := oe.Occupant
	if o.Writer != s.writer || o.Seq != s.heads[o.Tenant].next || s.signer.Verify(*o) != nil {
		return nil
	}
	return o
}

// Kind is mac, gap, reorder, prev or unlinked.
type ChainProblem struct {
	Index  int    `json:"index"`
	Tenant string `json:"tenant"`
	Writer string `json:"writer,omitempty"`
	Seq    uint64 `json:"seq"`
	Kind   string `json:"kind"`
	Detail string `json:"detail"`
}

type ChainSummary struct {
	Tenant  string `json:"tenant"`
	Writer  string `json:"writer"`
	Records int    `json:"records"`
	HeadSeq uint64 `json:"head_seq"`
	HeadMAC []byte `json:"head_mac"`
}

type ChainReport struct {
	Records  int            `json:"records"`
	Unlinked int            `json:"unlinked"`
	Chains   []ChainSummary `json:"chains"`
	Problems []ChainProblem `json:"problems"`
}

func (r ChainReport) OK() bool { return len(r.Problems) == 0 }

type chainKey struct{ tenant, writer string }

type ChainChecker struct {
	verifier EnvelopeVerifier
	report   ChainReport
	chains   map[chainKey]int
	linked   map[string]bool
}

func NewChainChecker(v EnvelopeVerifier) *ChainChecker {
	return &ChainChecker{verifier: v, chains: map[chainKey]int{}, linked: map[string]bool{}}
}

func (c *ChainChecker) Check(env Envelope) {
	recordIdx := c.report.Records
	c.report.Records++
	problem := func(kind, detail string) {
		c.report.Problems = append(c.report.Problems, ChainProblem{Index: recordIdx, Tenant: env.Tenant, Writer: env.Writer, Seq: env.Seq, Kind: kind, Detail: detail})
	}
	if err := c.verifier.Verify(env); err != nil {
		problem("mac", err.Error())
	}
	if env.Writer == "" {
		c.report.Unlinked++
		if c.linked[env.Tenant] {
			problem("unlinked", "unlinked record after the tenant's chain began")
		}
		return
	}
	c.linked[env.Tenant] = true
	key := chainKey{env.Tenant, env.Writer}
	chainIdx, seen := c.chains[key]
	var want uint64
	var wantPrev []byte
	if seen {
		want, wantPrev = c.report.Chains[chainIdx].HeadSeq+1, c.report.Chains[chainIdx].HeadMAC
	} else {
		chainIdx = len(c.report.Chains)
		c.chains[key] = chainIdx
		c.report.Chains = append(c.report.Chains, ChainSummary{Tenant: env.Tenant, Writer: env.Writer})
	}
	switch {
	case env.Seq > want:
		problem("gap", fmt.Sprintf("expected seq %d, got %d: %d record(s) missing", want, env.Seq, env.Seq-want))
	case env.Seq < want:
		problem("reorder", fmt.Sprintf("expected seq %d, got %d", want, env.Seq))
	case !bytes.Equal(env.Prev, wantPrev):
		problem("prev", "prev link does not match the preceding record's MAC")
	}
	ch := &c.report.Chains[chainIdx]
	ch.Records++
	ch.HeadSeq, ch.HeadMAC = env.Seq, env.MAC
}

func (c *ChainChecker) Report() ChainReport { return c.report }

// A truncated tail or a whole deleted chain is undetectable from the log alone;
// compare Chains against an external anchor.
func VerifyFile(path string, v EnvelopeVerifier) (ChainReport, error) {
	c := NewChainChecker(v)
	err := EachRecord(path, func(env Envelope) bool {
		c.Check(env)
		return true
	})
	return c.Report(), err
}
