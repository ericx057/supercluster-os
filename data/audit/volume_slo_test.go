package audit

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestVolume_5000PrincipalsSignedAndVerified(t *testing.T) {
	const n = 5000
	const swarm = "swarm-attribution-slo"

	signer := NewHMACEnvelopeSigner(testKey32(0x07))
	inmem := NewInMemSink()
	sink := NewSignedSink(inmem, signer)
	ts := time.Unix(1_700_000_000, 0).UTC()
	ctx := context.Background()

	agentID := func(i int) string { return fmt.Sprintf("agent-%05d", i) }

	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			env := Envelope{
				Topic:          TopicDataIntent,
				Tenant:         "acme",
				Payload:        []byte("federated_query"),
				Timestamp:      ts,
				AgentID:        agentID(i),
				ParentWorkflow: swarm,
			}
			mac, err := signer.Sign(env)
			if err != nil {
				t.Errorf("sign %s: %v", agentID(i), err)
				return
			}
			env.MAC = mac
			if err := sink.Append(ctx, env); err != nil {
				t.Errorf("append %s (MAC must verify at the sink): %v", agentID(i), err)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	got := inmem.All()
	if len(got) != n {
		t.Fatalf("sealed envelope count = %d, want %d", len(got), n)
	}

	seen := make(map[string]struct{}, n)
	for _, env := range got {
		if err := signer.Verify(env); err != nil {
			t.Fatalf("envelope %q failed re-verification: %v", env.AgentID, err)
		}
		if env.ParentWorkflow != swarm {
			t.Fatalf("envelope %q cohort = %q, want %q", env.AgentID, env.ParentWorkflow, swarm)
		}
		if _, dup := seen[env.AgentID]; dup {
			t.Fatalf("duplicate AgentID %q — principals must be distinct", env.AgentID)
		}
		seen[env.AgentID] = struct{}{}
	}
	if len(seen) != n {
		t.Fatalf("distinct AgentIDs = %d, want %d", len(seen), n)
	}
	for i := 0; i < n; i++ {
		if _, ok := seen[agentID(i)]; !ok {
			t.Fatalf("principal %q missing from the sealed attribution set", agentID(i))
		}
	}

	t.Logf("sealed+verified %d principals in %s (%.0f envelopes/sec)",
		n, elapsed, float64(n)/elapsed.Seconds())
}

func BenchmarkEnvelopeSignVerify(b *testing.B) {
	signer := NewHMACEnvelopeSigner(testKey32(0x07))
	env := v4Envelope()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mac, err := signer.Sign(env)
		if err != nil {
			b.Fatal(err)
		}
		env.MAC = mac
		if err := signer.Verify(env); err != nil {
			b.Fatal(err)
		}
	}
}
