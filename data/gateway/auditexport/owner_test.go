package auditexport

import (
	"context"
	"strings"
	"testing"
)

func TestExportCarriesOwnerUnderItsWireName(t *testing.T) {
	const owner = "0123456789abcdef0123456789abcdef"
	ctx := context.Background()
	store := newTestStore(t, startEtcd(t), "/test")
	s := sink("acme", "s3-main")
	if _, err := store.PutSink(ctx, s); err != nil {
		t.Fatal(err)
	}
	envs := chain("acme", 2)
	envs[0].OwnerUserID = owner
	put := &fakePutter{}
	e := newExporter(store, fakeSource{"acme": envs}, put, "acme")
	e.Tick(ctx)

	body := string(put.objects["acme-audit/"+ObjectKey(s, 0, 1)])
	lines := strings.Split(strings.TrimSpace(body), "\n")
	if len(lines) != 2 {
		t.Fatalf("want 2 lines, got %q", body)
	}
	if !strings.Contains(lines[0], `"owner_user_id":"`+owner+`"`) {
		t.Fatalf("owned line lacks owner_user_id: %s", lines[0])
	}
	if strings.Contains(lines[1], "owner") {
		t.Fatalf("an ownerless line must not mention an owner: %s", lines[1])
	}
}
