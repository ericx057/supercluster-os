package govquery

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const fakeSecretToken = "SECRET-TOKEN-abc123"

func TestExitSweep_BackendCallsBoundedPerRead(t *testing.T) {
	const N = 20

	calls := 0
	in, _, _ := baseInputs(t, &calls)

	for i := range N {
		calls = 0
		_, err := GovernedRead(context.Background(), in)
		if err != nil {
			t.Fatalf("iteration %d: GovernedRead: %v", i, err)
		}
		if calls != 1 {
			t.Fatalf("iteration %d: Stream called %d times, want exactly 1 per GovernedRead", i, calls)
		}
	}
}

func TestExitSweep_NoTokenLeakInAuditOrLogs(t *testing.T) {
	calls := 0
	in, _, aud := baseInputs(t, &calls)

	in.Caller.Attestation = fakeSecretToken
	in.Caller.IssuedBy = fakeSecretToken
	in.Query.Cursor = fakeSecretToken

	_, err := GovernedRead(context.Background(), in)
	if err != nil {
		t.Fatalf("GovernedRead: %v", err)
	}

	if len(aud.envs) == 0 {
		t.Fatal("no audit envelopes emitted; cannot assert token absence")
	}

	for i, env := range aud.envs {
		serialized := fmt.Sprintf("%+v", env)
		if strings.Contains(serialized, fakeSecretToken) {
			t.Fatalf("audit envelope[%d] contains the fake token %q: %s",
				i, fakeSecretToken, serialized)
		}
		if strings.Contains(string(env.Payload), fakeSecretToken) {
			t.Fatalf("audit envelope[%d].Payload contains the fake token %q",
				i, fakeSecretToken)
		}
	}
}

var _ core.Adapter = fakeAdapter{}
