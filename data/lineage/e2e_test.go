package lineage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
)

type e2eFixture struct {
	sink  *captureSink
	store *InMemStore
	svc   *Service
}

func newE2EFixture(t *testing.T) *e2eFixture {
	t.Helper()
	withFixedNow(t, fixedNow())
	sink := &captureSink{}
	store := NewInMemStore()
	svc, err := NewService(sink, store, WithServiceClock(frozenClock(fixedNow())))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return &e2eFixture{sink: sink, store: store, svc: svc}
}

func TestEndToEnd_ReadReadWriteWriteLineage(t *testing.T) {
	const tenant = "tenant-acme"

	f := newE2EFixture(t)

	r1 := mustNewResultID(t)
	r2 := mustNewResultID(t)
	m1 := mustNewResultID(t)
	m2 := mustNewResultID(t)

	rowAValue := []byte("row-a")
	rowBValue := []byte("row-b")
	h1 := HashRow(rowAValue)
	h2 := HashRow(rowBValue)

	linkM1 := mustNewResultID(t)
	linkM2 := mustNewResultID(t)

	role := RoleLineageRequirement{RequireLineage: true, RoleID: "writer"}

	var recM1 LinkRecord
	var recM2 LinkRecord

	t.Run("RecordMutation_M1_EmitsCanonicalEnvelope", func(t *testing.T) {
		mc := MutationContext{
			LinkID:           linkM1.String(),
			Tenant:           tenant,
			MutationResultID: m1,
			DerivedFrom:      []ResultID{r1, r2},
			RowHashes:        []string{h1, h2},
			Source:           "finance_db",
			Operation:        "INSERT",
			Target:           "ledger.txns",
			Role:             role,
		}
		rec, err := f.svc.RecordMutation(context.Background(), mc)
		if err != nil {
			t.Fatalf("RecordMutation M1: %v", err)
		}
		recM1 = rec

		if got := f.sink.CallCount(); got != 1 {
			t.Fatalf("sink.CallCount = %d, want 1", got)
		}
		envs := f.sink.Envelopes()
		env := envs[0]
		if env.Topic != TopicLineageLink {
			t.Fatalf("Topic = %q, want %q", env.Topic, TopicLineageLink)
		}
		if env.Tenant != tenant {
			t.Fatalf("Tenant = %q, want %q", env.Tenant, tenant)
		}
		decoded, err := UnmarshalLinkRecord(env.Payload)
		if err != nil {
			t.Fatalf("UnmarshalLinkRecord: %v", err)
		}
		if decoded.LinkID != rec.LinkID {
			t.Fatalf("decoded.LinkID = %q, want %q", decoded.LinkID, rec.LinkID)
		}
		if decoded.Tenant != tenant {
			t.Fatalf("decoded.Tenant = %q, want %q", decoded.Tenant, tenant)
		}
		if decoded.MutationResultID != m1 {
			t.Fatalf("decoded.MutationResultID = %q, want %q", decoded.MutationResultID, m1)
		}
		if len(decoded.DerivedFrom) != 2 ||
			decoded.DerivedFrom[0] != r1 ||
			decoded.DerivedFrom[1] != r2 {
			t.Fatalf("decoded.DerivedFrom = %v, want [%q %q]", decoded.DerivedFrom, r1, r2)
		}
		if len(decoded.RowHashes) != 2 ||
			decoded.RowHashes[0] != h1 ||
			decoded.RowHashes[1] != h2 {
			t.Fatalf("decoded.RowHashes = %v, want [%q %q]", decoded.RowHashes, h1, h2)
		}
		if decoded.Operation != "INSERT" {
			t.Fatalf("decoded.Operation = %q, want INSERT", decoded.Operation)
		}
	})

	t.Run("RecordMutation_M2_ChainsFromM1", func(t *testing.T) {
		mc := MutationContext{
			LinkID:           linkM2.String(),
			Tenant:           tenant,
			MutationResultID: m2,
			DerivedFrom:      []ResultID{m1},
			RowHashes:        nil,
			Source:           "warehouse",
			Operation:        "UPSERT",
			Target:           "rollups.daily",
			Role:             role,
		}
		rec, err := f.svc.RecordMutation(context.Background(), mc)
		if err != nil {
			t.Fatalf("RecordMutation M2: %v", err)
		}
		recM2 = rec
		if got := f.sink.CallCount(); got != 2 {
			t.Fatalf("sink.CallCount = %d, want 2", got)
		}
	})

	t.Run("BackwardWalk_FromM2_ReturnsTwoNodes", func(t *testing.T) {
		res, err := f.svc.Walk(context.Background(), tenant, m2, DirectionBackward)
		if err != nil {
			t.Fatalf("Walk backward: %v", err)
		}
		if res.Truncated {
			t.Fatalf("Truncated = true, want false")
		}
		if res.Direction != DirectionBackward {
			t.Fatalf("Direction = %v, want backward", res.Direction)
		}
		if res.Seed != m2 {
			t.Fatalf("Seed = %q, want %q", res.Seed, m2)
		}
		if got, want := len(res.Nodes), 2; got != want {
			t.Fatalf("len(Nodes) = %d, want %d; nodes=%+v", got, want, res.Nodes)
		}
		if res.Nodes[0].Depth != 1 || res.Nodes[0].LinkRecord.LinkID != recM2.LinkID {
			t.Fatalf("Nodes[0] = (depth=%d, linkID=%q), want (1, %q)",
				res.Nodes[0].Depth, res.Nodes[0].LinkRecord.LinkID, recM2.LinkID)
		}
		if res.Nodes[1].Depth != 2 || res.Nodes[1].LinkRecord.LinkID != recM1.LinkID {
			t.Fatalf("Nodes[1] = (depth=%d, linkID=%q), want (2, %q)",
				res.Nodes[1].Depth, res.Nodes[1].LinkRecord.LinkID, recM1.LinkID)
		}
	})

	t.Run("ForwardWalk_FromR1_ReturnsTwoNodes", func(t *testing.T) {
		res, err := f.svc.Walk(context.Background(), tenant, r1, DirectionForward)
		if err != nil {
			t.Fatalf("Walk forward: %v", err)
		}
		if got, want := len(res.Nodes), 2; got != want {
			t.Fatalf("len(Nodes) = %d, want %d; nodes=%+v", got, want, res.Nodes)
		}
		if res.Nodes[0].Depth != 1 || res.Nodes[0].LinkRecord.LinkID != recM1.LinkID {
			t.Fatalf("Nodes[0] = (depth=%d, linkID=%q), want (1, %q)",
				res.Nodes[0].Depth, res.Nodes[0].LinkRecord.LinkID, recM1.LinkID)
		}
		if res.Nodes[1].Depth != 2 || res.Nodes[1].LinkRecord.LinkID != recM2.LinkID {
			t.Fatalf("Nodes[1] = (depth=%d, linkID=%q), want (2, %q)",
				res.Nodes[1].Depth, res.Nodes[1].LinkRecord.LinkID, recM2.LinkID)
		}
	})

	t.Run("ForwardWalk_FromM1_ReturnsOneNode", func(t *testing.T) {
		res, err := f.svc.Walk(context.Background(), tenant, m1, DirectionForward)
		if err != nil {
			t.Fatalf("Walk forward from m1: %v", err)
		}
		if got, want := len(res.Nodes), 1; got != want {
			t.Fatalf("len(Nodes) = %d, want %d; nodes=%+v", got, want, res.Nodes)
		}
		if res.Nodes[0].Depth != 1 || res.Nodes[0].LinkRecord.LinkID != recM2.LinkID {
			t.Fatalf("Nodes[0] = (depth=%d, linkID=%q), want (1, %q)",
				res.Nodes[0].Depth, res.Nodes[0].LinkRecord.LinkID, recM2.LinkID)
		}
	})

	t.Run("Forgotten_ByRowHash_SurfacesM1AndM2", func(t *testing.T) {
		res, err := f.svc.Forgotten(context.Background(), tenant,
			[]ForgottenSeed{{RowHash: h1}})
		if err != nil {
			t.Fatalf("Forgotten: %v", err)
		}
		if res.Tenant != tenant {
			t.Fatalf("Tenant = %q, want %q", res.Tenant, tenant)
		}
		if res.Truncated {
			t.Fatalf("Truncated = true, want false")
		}
		if got, want := len(res.Candidates), 2; got != want {
			t.Fatalf("len(Candidates) = %d, want %d; got=%+v", got, want, res.Candidates)
		}
		wantLinkIDs := []string{recM1.LinkID, recM2.LinkID}
		sort.Strings(wantLinkIDs)
		for i, want := range wantLinkIDs {
			if got := res.Candidates[i].LinkRecord.LinkID; got != want {
				t.Fatalf("Candidates[%d].LinkID = %q, want %q", i, got, want)
			}
			reasons := res.Candidates[i].Reasons
			if len(reasons) != 1 {
				t.Fatalf("Candidates[%d].Reasons = %v, want one entry", i, reasons)
			}
			wantReason := "rowhash:" + h1
			if reasons[0] != wantReason {
				t.Fatalf("Candidates[%d].Reasons[0] = %q, want %q",
					i, reasons[0], wantReason)
			}
		}
	})

	t.Run("BoundedDepth_TruncatesChainOfFive", func(t *testing.T) {
		depthFix := newE2EFixture(t)
		svc, err := NewService(depthFix.sink, depthFix.store,
			WithServiceClock(frozenClock(fixedNow())),
			WithServiceWalkLimits(2, DefaultMaxFanout))
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		seedR := mustNewResultID(t)
		prev := seedR
		var lastRec LinkRecord
		for i := 1; i <= 5; i++ {
			linkID := mustNewResultID(t).String()
			mResult := mustNewResultID(t)
			mc := MutationContext{
				LinkID:           linkID,
				Tenant:           tenant,
				MutationResultID: mResult,
				DerivedFrom:      []ResultID{prev},
				Source:           "chain_db",
				Operation:        "INSERT",
				Target:           "chain.txns",
				Role:             role,
			}
			rec, err := svc.RecordMutation(context.Background(), mc)
			if err != nil {
				t.Fatalf("RecordMutation chain[%d]: %v", i, err)
			}
			lastRec = rec
			prev = mResult
		}
		_ = lastRec
		res, walkErr := svc.Walk(context.Background(), tenant, seedR, DirectionForward)
		if !errors.Is(walkErr, ErrDepthExceeded) {
			t.Fatalf("Walk: err = %v, want ErrDepthExceeded", walkErr)
		}
		if !res.Truncated {
			t.Fatalf("Truncated = false, want true")
		}
		if len(res.Nodes) == 0 {
			t.Fatalf("Nodes empty; want partial result before truncation")
		}
	})

	t.Run("RequireLineage_GateDeniesEmptyDerivedFrom", func(t *testing.T) {
		callsBefore := f.sink.CallCount()
		mc := MutationContext{
			LinkID:           mustNewResultID(t).String(),
			Tenant:           tenant,
			MutationResultID: mustNewResultID(t),
			DerivedFrom:      nil,
			Source:           "finance_db",
			Operation:        "INSERT",
			Target:           "ledger.txns",
			Role:             role,
		}
		_, err := f.svc.RecordMutation(context.Background(), mc)
		if err == nil {
			t.Fatalf("RecordMutation: expected ErrLineageRequired, got nil")
		}
		if !errors.Is(err, ErrLineageRequired) {
			t.Fatalf("errors.Is(ErrLineageRequired) = false; err = %v", err)
		}
		if got := f.sink.CallCount(); got != callsBefore {
			t.Fatalf("sink.CallCount = %d, want unchanged %d", got, callsBefore)
		}
	})

	t.Run("RTBF_DoesNotMutateStore", func(t *testing.T) {
		_, err := f.svc.Forgotten(context.Background(), tenant,
			[]ForgottenSeed{{RowHash: h1}})
		if err != nil {
			t.Fatalf("Forgotten: %v", err)
		}
		if _, err := f.store.GetByLinkID(context.Background(), tenant, recM1.LinkID); err != nil {
			t.Fatalf("M1 missing after RTBF surface call: %v", err)
		}
		if _, err := f.store.GetByLinkID(context.Background(), tenant, recM2.LinkID); err != nil {
			t.Fatalf("M2 missing after RTBF surface call: %v", err)
		}
	})

	t.Run("HTTPHandler_WalkBackwardMatchesInMemory", func(t *testing.T) {
		h, err := NewWalkHandler(f.svc, HandlerOptions{
			Tenant: func(_ *http.Request) (string, error) { return tenant, nil },
		})
		if err != nil {
			t.Fatalf("NewWalkHandler: %v", err)
		}
		req := httptest.NewRequest(http.MethodGet,
			"/lineage/walk?result_id="+m2.String()+"&direction=backward", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", w.Code, w.Body.String())
		}
		if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("Content-Type = %q, want application/json prefix", ct)
		}

		want, err := f.svc.Walk(context.Background(), tenant, m2, DirectionBackward)
		if err != nil {
			t.Fatalf("Walk: %v", err)
		}

		var got struct {
			Nodes []struct {
				LinkRecord struct {
					LinkID string `json:"link_id"`
				} `json:"LinkRecord"`
				Depth int `json:"Depth"`
			} `json:"Nodes"`
			Truncated bool `json:"Truncated"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("Unmarshal: %v; body=%s", err, w.Body.String())
		}
		if got.Truncated != want.Truncated {
			t.Fatalf("Truncated = %v, want %v", got.Truncated, want.Truncated)
		}
		if len(got.Nodes) != len(want.Nodes) {
			t.Fatalf("len(Nodes) = %d, want %d; body=%s",
				len(got.Nodes), len(want.Nodes), w.Body.String())
		}
		for i := range got.Nodes {
			if got.Nodes[i].Depth != want.Nodes[i].Depth {
				t.Fatalf("Nodes[%d].Depth = %d, want %d",
					i, got.Nodes[i].Depth, want.Nodes[i].Depth)
			}
			if got.Nodes[i].LinkRecord.LinkID != want.Nodes[i].LinkRecord.LinkID {
				t.Fatalf("Nodes[%d].LinkID = %q, want %q",
					i, got.Nodes[i].LinkRecord.LinkID,
					want.Nodes[i].LinkRecord.LinkID)
			}
		}
	})

	t.Run("AuditContentDiscipline_NoRowValueLeaks", func(t *testing.T) {
		envs := f.sink.Envelopes()
		if got, min := len(envs), 2; got < min {
			t.Fatalf("len(envs) = %d, want >= %d", got, min)
		}
		for i, env := range envs {
			if bytes.Contains(env.Payload, rowAValue) {
				t.Fatalf("envelope[%d].Payload leaked %q: %s", i, rowAValue, env.Payload)
			}
			if bytes.Contains(env.Payload, rowBValue) {
				t.Fatalf("envelope[%d].Payload leaked %q: %s", i, rowBValue, env.Payload)
			}
			if env.Topic != TopicLineageLink {
				t.Fatalf("envelope[%d].Topic = %q, want %q",
					i, env.Topic, TopicLineageLink)
			}
		}
		if !bytes.Contains(envs[0].Payload, []byte(h1)) {
			t.Fatalf("envelope[0].Payload missing h1=%q", h1)
		}
		if !bytes.Contains(envs[0].Payload, []byte(h2)) {
			t.Fatalf("envelope[0].Payload missing h2=%q", h2)
		}
	})
}
