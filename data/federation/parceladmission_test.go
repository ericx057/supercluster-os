package federation

import (
	"context"
	"errors"
	"testing"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/audit"
	"github.com/ericx057/supercluster-dataplane/data/federation/admission"
)

type recordingSink struct{ envs []audit.Envelope }

func (s *recordingSink) Append(_ context.Context, env audit.Envelope) error {
	s.envs = append(s.envs, env)
	return nil
}

func (s *recordingSink) topics(topic string) int {
	n := 0
	for _, e := range s.envs {
		if e.Topic == topic {
			n++
		}
	}
	return n
}

func admissionRPM(t *testing.T, rpm int) *admission.Controller {
	t.Helper()
	c, err := admission.NewController(admission.Limits{
		DefaultAgentRPM:   rpm,
		DefaultAgentCost:  1_000_000,
		SwarmRPM:          1_000_000,
		DefaultBackendRPM: 1_000_000,
		CostTTL:           time.Minute,
		ReplicaShare:      1,
	}, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestParcel_AdmissionPrecedesPreconditionsAndAudit(t *testing.T) {
	caller := agentPrincipal("agent-1", "crm")
	for _, tc := range []struct {
		name string
		call func(f *Federator) error
	}{
		{"issue", func(f *Federator) error {
			_, err := f.Issue(context.Background(), caller, crmQuery())
			return err
		}},
		{"handoff", func(f *Federator) error {
			_, err := f.Handoff(context.Background(), caller, []string{"garbage"}, "agent-2")
			return err
		}},
		{"open", func(f *Federator) error {
			_, err := f.Open(context.Background(), caller, "garbage")
			return err
		}},
	} {
		pf := newParcelFixture(t, parcelTwoSourceYAML)
		adm := admissionRPM(t, 1)
		pf.f.gov.Admission = adm
		pf.f.bounds.ParcelMaxHop = 0
		if err := adm.AdmitAgent(caller); err != nil {
			t.Fatalf("%s: setup admit: %v", tc.name, err)
		}
		sink := &recordingSink{}
		pf.f.prov.Audit = sink

		err := tc.call(pf.f)

		var ce *core.Error
		if !errors.As(err, &ce) || ce.Code != core.RATE_LIMITED {
			t.Errorf("%s: want RATE_LIMITED (admission runs before preconditions), got %v", tc.name, err)
			continue
		}
		if n := sink.topics(audit.TopicDataMovement); n != 0 {
			t.Errorf("%s: an unadmitted caller must buy no movement-audit write, got %d", tc.name, n)
		}
		if n := sink.topics(audit.TopicDataIntent); n != 1 {
			t.Errorf("%s: the admission denial must still be attributable, want 1 intent envelope, got %d", tc.name, n)
		}
	}
}

func TestHandoff_IsMetered(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	pf.f.gov.Admission = admissionRPM(t, 1)
	caller := agentPrincipal("agent-1", "crm")

	_, first := pf.f.Handoff(context.Background(), caller, []string{"garbage"}, "agent-2")
	wantCode(t, first, core.SIGNATURE_REJECTED)

	_, second := pf.f.Handoff(context.Background(), caller, []string{"garbage"}, "agent-2")
	wantCode(t, second, core.RATE_LIMITED)
}

func TestIssue_ConsumesTwoRateSlots_ParcelLayerAndQuery(t *testing.T) {
	pf := newParcelFixture(t, parcelTwoSourceYAML)
	adm := admissionRPM(t, 2)
	pf.f.gov.Admission = adm
	caller := agentPrincipal("agent-1", "crm")

	if _, err := pf.f.Issue(context.Background(), caller, crmQuery()); err != nil {
		t.Fatalf("Issue under a 2 RPM ceiling must succeed: %v", err)
	}
	if err := adm.AdmitAgent(caller); err == nil {
		t.Fatal("one Issue must consume BOTH rate slots (parcel layer + Federator.Query)")
	}
}
