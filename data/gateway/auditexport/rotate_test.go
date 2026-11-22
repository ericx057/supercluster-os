package auditexport

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

type idPutter struct {
	fakePutter
	ids []string
}

func (p *idPutter) Put(ctx context.Context, s Sink, key string, body []byte) error {
	p.ids = append(p.ids, s.ExternalID)
	return p.fakePutter.Put(ctx, s, key, body)
}

func putLegacy(t *testing.T, store *Store, s Sink) {
	t.Helper()
	b, _ := json.Marshal(struct {
		ID         string    `json:"id"`
		Tenant     string    `json:"tenant"`
		Bucket     string    `json:"bucket"`
		Prefix     string    `json:"prefix,omitempty"`
		Region     string    `json:"region"`
		RoleARN    string    `json:"role_arn"`
		ExternalID string    `json:"external_id"`
		UpdatedAt  time.Time `json:"updated_at"`
		UpdatedBy  string    `json:"updated_by,omitempty"`
	}{s.ID, s.Tenant, s.Bucket, s.Prefix, s.Region, s.RoleARN, s.ExternalID,
		time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), "console@acme"})
	if _, err := store.cli.Put(context.Background(), store.sinkKey(s.Tenant, s.ID), string(b)); err != nil {
		t.Fatal(err)
	}
}

func onlySink(t *testing.T, store *Store, tenant string) Sink {
	t.Helper()
	got, err := store.Sinks(context.Background(), tenant)
	if err != nil || len(got) != 1 {
		t.Fatalf("sinks = %+v (%v)", got, err)
	}
	return got[0]
}

func TestOldStoredSinkLoadsAsLegacyAndNewOnesAreMinted(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	putLegacy(t, store, sink("acme", "s3-main"))
	if g := onlySink(t, store, "acme"); g.ExternalIDMinted || g.PendingExternalID != "" || g.ExternalID != "ext-acme" {
		t.Fatalf("legacy sink loaded as %+v", g)
	}
	fresh, err := store.PutSink(ctx, sink("globex", "s3-main"))
	if err != nil || !fresh.ExternalIDMinted || !onlySink(t, store, "globex").ExternalIDMinted {
		t.Fatalf("new sink not marked minted: %+v (%v)", fresh, err)
	}
}

func TestRotateThenConfirmKeepsExportState(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	putLegacy(t, store, s)
	src := fakeSource{"acme": chain("acme", 3)}
	put := &idPutter{}
	e := newExporter(store, src, put, "acme")
	e.Tick(ctx)
	before, _, _ := store.State(ctx, "acme", s.ID)

	rot, err := store.RotateExternalID(ctx, "acme", s.ID)
	if err != nil || len(rot.PendingExternalID) != 32 || rot.ExternalID != "ext-acme" || rot.ExternalIDMinted {
		t.Fatalf("rotate = %+v (%v)", rot, err)
	}
	edit := s
	edit.Bucket = "acme-audit-2"
	if got, err := store.PutSink(ctx, edit); err != nil || got.PendingExternalID != rot.PendingExternalID {
		t.Fatalf("an edit dropped the pending id: %+v (%v)", got, err)
	}
	src["acme"] = chain("acme", 4)
	e.Tick(ctx)

	var probed string
	store.Probe = func(_ context.Context, p Sink) error { probed = p.ExternalID; return nil }
	done, err := store.ConfirmExternalID(ctx, "acme", s.ID)
	if err != nil || probed != rot.PendingExternalID {
		t.Fatalf("confirm: probed %q want %q (%v)", probed, rot.PendingExternalID, err)
	}
	if done.ExternalID != rot.PendingExternalID || done.PendingExternalID != "" || !done.ExternalIDMinted {
		t.Fatalf("confirm returned %+v", done)
	}
	if g := onlySink(t, store, "acme"); g != done {
		t.Fatalf("stored %+v, returned %+v", g, done)
	}
	src["acme"] = chain("acme", 5)
	e.Tick(ctx)
	after, _, _ := store.State(ctx, "acme", s.ID)
	if before.Exported != 3 || after.Exported != 5 || after.CursorVersion != before.CursorVersion {
		t.Fatalf("cursor before %+v after %+v", before, after)
	}
	want := []string{"ext-acme", "ext-acme", rot.PendingExternalID}
	if len(put.ids) != 3 || put.ids[0] != want[0] || put.ids[1] != want[1] || put.ids[2] != want[2] {
		t.Fatalf("puts used ids %v, want %v", put.ids, want)
	}
}

func TestConfirmRefusedByTrustPolicyChangesNothing(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	putLegacy(t, store, sink("acme", "s3-main"))
	rot, err := store.RotateExternalID(ctx, "acme", "s3-main")
	if err != nil {
		t.Fatal(err)
	}
	store.Probe = func(context.Context, Sink) error { return errors.New("AccessDenied") }
	if _, err := store.ConfirmExternalID(ctx, "acme", "s3-main"); !errors.Is(err, ErrExternalIDNotAccepted) {
		t.Fatalf("confirm err = %v, want ErrExternalIDNotAccepted", err)
	}
	if g := onlySink(t, store, "acme"); g != rot {
		t.Fatalf("a refused confirm changed the sink: %+v, was %+v", g, rot)
	}
}

func TestConfirmLosesToAConcurrentRotate(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	putLegacy(t, store, sink("acme", "s3-main"))
	if _, err := store.RotateExternalID(ctx, "acme", "s3-main"); err != nil {
		t.Fatal(err)
	}
	var second Sink
	store.Probe = func(context.Context, Sink) error {
		var err error
		second, err = store.RotateExternalID(ctx, "acme", "s3-main")
		return err
	}
	if _, err := store.ConfirmExternalID(ctx, "acme", "s3-main"); err == nil {
		t.Fatal("confirm promoted an ID that was rotated away during the probe")
	}
	if g := onlySink(t, store, "acme"); g != second || g.ExternalID != "ext-acme" {
		t.Fatalf("sink = %+v, want the second rotate %+v", g, second)
	}
}

func TestRotateAndConfirmAreTenantScoped(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	putLegacy(t, store, sink("acme", "s3-main"))
	store.Probe = func(context.Context, Sink) error { return nil }
	if _, err := store.RotateExternalID(ctx, "globex", "s3-main"); !errors.Is(err, ErrNoSink) {
		t.Fatalf("globex rotate err = %v", err)
	}
	if _, err := store.ConfirmExternalID(ctx, "acme", "s3-main"); !errors.Is(err, ErrNoPendingExternalID) {
		t.Fatalf("confirm without rotate err = %v", err)
	}
	if _, err := store.RotateExternalID(ctx, "acme", "s3-main"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ConfirmExternalID(ctx, "globex", "s3-main"); !errors.Is(err, ErrNoSink) {
		t.Fatalf("globex confirm err = %v", err)
	}
	if g := onlySink(t, store, "acme"); g.ExternalID != "ext-acme" || g.PendingExternalID == "" {
		t.Fatalf("acme sink = %+v", g)
	}
}

func TestAWSPutterProbeAssumesTheRoleWithTheGivenID(t *testing.T) {
	st := &fakeSTS{}
	p := &AWSPutter{STS: st}
	s := sink("acme", "s3-main")
	s.ExternalID = "pending-id"
	if err := p.Probe(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if aws.ToString(st.got.RoleArn) != s.RoleARN || aws.ToString(st.got.ExternalId) != "pending-id" ||
		aws.ToString(st.got.RoleSessionName) != "audit-export-acme" {
		t.Fatalf("assume role input: %+v", st.got)
	}
}
