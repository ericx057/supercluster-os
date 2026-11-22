package audit

import (
	"bytes"
	"context"
	"encoding/hex"
	"path/filepath"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/identity/agent"
)

func ownerFixture() Envelope {
	env := lineageEnvelope()
	env.Writer, env.Seq, env.Prev = "w1", 3, []byte("prev")
	return env
}

func TestOwnerSuffix_OwnerlessMACMatchesGoldenAndStillVerifies(t *testing.T) {
	const golden = "5d19d836edd6484dbf94b22dd933ffa003890c13f26e38e51596685c700fc143"
	s := NewHMACEnvelopeSigner(bytes.Repeat([]byte{0x42}, 32))
	env := ownerFixture()
	mac, err := s.Sign(env)
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(mac); got != golden {
		t.Fatalf("owner-less MAC changed: got %s want %s", got, golden)
	}
	want, _ := hex.DecodeString(golden)
	env.MAC = want
	if err := s.Verify(env); err != nil {
		t.Fatalf("pre-ownerv1 record must still verify: %v", err)
	}
}

func TestOwnerSuffix_DifferentOwnersProduceDifferentMACs(t *testing.T) {
	s := NewHMACEnvelopeSigner(bytes.Repeat([]byte{0x42}, 32))
	sign := func(e Envelope) Envelope {
		mac, err := s.Sign(e)
		if err != nil {
			t.Fatal(err)
		}
		e.MAC = mac
		return e
	}
	for _, tc := range []struct {
		name string
		base func() Envelope
	}{
		{"agentless", func() Envelope { return Envelope{Topic: TopicDataResult, Tenant: "acme", Payload: []byte("x")} }},
		{"v4", v4Envelope},
		{"lineage", lineageEnvelope},
		{"chained", ownerFixture},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e1, e2 := tc.base(), tc.base()
			e1.OwnerUserID, e2.OwnerUserID = "u1", "u2"
			e1, e2 = sign(e1), sign(e2)
			if bytes.Equal(e1.MAC, e2.MAC) {
				t.Fatal("different owners must produce different MACs")
			}
			if err := s.Verify(e1); err != nil {
				t.Fatalf("round trip: %v", err)
			}
			if bytes.Equal(e1.MAC, sign(tc.base()).MAC) {
				t.Fatal("an owned envelope must not share the owner-less MAC")
			}
			for name, mutate := range map[string]func(*Envelope){
				"swap":  func(e *Envelope) { e.OwnerUserID = "u2" },
				"strip": func(e *Envelope) { e.OwnerUserID = "" },
			} {
				forged := e1
				mutate(&forged)
				if s.Verify(forged) == nil {
					t.Fatalf("%s: tampered owner must not verify", name)
				}
			}
			added := sign(tc.base())
			added.OwnerUserID = "u1"
			if s.Verify(added) == nil {
				t.Fatal("an owner added after signing must not verify")
			}
		})
	}
}

func TestOwnerFileSinkRoundTrip(t *testing.T) {
	s := linkSigner()
	for _, tc := range []struct {
		name   string
		mutate func(*Envelope)
	}{
		{"owner only", func(e *Envelope) { e.AgentID, e.ParentWorkflow, e.OwnerUserID = "a1", "wf", "u1" }},
		{"owner and lineage", func(e *Envelope) {
			e.AgentID, e.ParentWorkflow, e.ParentAgentID, e.RootAgentID, e.OwnerUserID = "sub", "wf", "r", "r", "u1"
		}},
		{"no owner", func(e *Envelope) { e.AgentID, e.ParentWorkflow = "a1", "wf" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "a.log")
			fs, err := NewFileSink(path)
			if err != nil {
				t.Fatal(err)
			}
			ls := NewLinkedSink(fs, s, "gw#host#boot1")
			env := signed(t, s, "acme", 0)
			tc.mutate(&env)
			env.MAC, _ = s.Sign(env)
			if err := ls.Append(context.Background(), env); err != nil {
				t.Fatal(err)
			}
			fs.Close()
			if r, err := VerifyFile(path, s); err != nil || !r.OK() {
				t.Fatalf("verify = %+v err %v", r, err)
			}
			envs, err := ReadAll(path)
			if err != nil || len(envs) != 1 {
				t.Fatalf("read: %v %d", err, len(envs))
			}
			if envs[0].OwnerUserID != env.OwnerUserID {
				t.Fatalf("owner = %q, want %q", envs[0].OwnerUserID, env.OwnerUserID)
			}
		})
	}
}

func TestOwnerSuffix_OpaqueOwnerIDPassesContentScanner(t *testing.T) {
	owner := agent.OpaqueID("550e8400-e29b-41d4-a716-446655440000")
	if len(owner) != 32 {
		t.Fatalf("OpaqueID = %q, want 32 hex", owner)
	}
	e := baseIntent()
	e.PrincipalID = owner
	if ce := scan(t, freshScanner(), e); ce != nil {
		t.Fatalf("a real owner id was rejected: %v", ce)
	}
}
