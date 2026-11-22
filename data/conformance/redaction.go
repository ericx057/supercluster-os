package conformance

import (
	"context"
	"encoding/json"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

var emailRe = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)

func runRedaction(t *testing.T, s Suite) {
	t.Helper()

	const canaryEmail = "alice@example.com"
	const canaryUUID = "550e8400-e29b-41d4-a716-446655440000"

	t.Run("Query_WithFilterValue_DoesNotLeakViaError", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		q := s.InvalidQuery
		q.Filter = core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "email",
			Values: []core.FilterValue{
				core.NewStringFilterValue(canaryEmail),
				core.NewStringFilterValue(canaryUUID),
			},
		}}
		_, err := a.Query(context.Background(), conn, q)
		if err == nil {
			t.Fatal("expected error for InvalidQuery, got nil")
		}
		ce, ok := err.(*core.Error)
		if !ok {
			t.Fatalf("expected *core.Error, got %T", err)
		}
		surfaces := []string{ce.Error(), ce.String()}
		if b, mErr := json.Marshal(ce); mErr == nil {
			surfaces = append(surfaces, string(b))
		}
		for _, surf := range surfaces {
			if strings.Contains(surf, canaryEmail) {
				t.Errorf("error surface leaked canary email: %q", surf)
			}
			if strings.Contains(surf, canaryUUID) {
				t.Errorf("error surface leaked canary UUID: %q", surf)
			}
		}
	})

	t.Run("Query_WithFilterValue_DoesNotLeakViaCapabilities", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		q := s.ValidQuery
		q.Filter = core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "id",
			Values: []core.FilterValue{
				core.NewStringFilterValue(canaryEmail),
			},
		}}
		_, _ = a.Query(context.Background(), conn, q)
		caps := a.Capabilities()
		b, err := json.Marshal(caps)
		if err != nil {
			t.Fatalf("Capabilities MarshalJSON failed: %v", err)
		}
		if strings.Contains(string(b), canaryEmail) {
			t.Errorf("Capabilities JSON leaked canary email: %s", b)
		}
	})

	t.Run("Health_JSONMarshal_HasNoRawValues", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		q := s.ValidQuery
		q.Filter = core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "email",
			Values: []core.FilterValue{
				core.NewStringFilterValue(canaryEmail),
			},
		}}
		_, _ = a.Query(context.Background(), conn, q)
		h, err := a.HealthCheck(context.Background(), conn)
		if err != nil {
			t.Fatalf("HealthCheck failed: %v", err)
		}
		b, err := json.Marshal(h)
		if err != nil {
			t.Fatalf("Health MarshalJSON failed: %v", err)
		}
		surf := string(b)
		if strings.Contains(surf, canaryEmail) {
			t.Errorf("Health JSON leaked canary email: %s", surf)
		}
		if emailRe.MatchString(surf) {
			t.Errorf("Health JSON contains email-shaped string: %s", surf)
		}
		if uuidLikeRe.MatchString(surf) {
			t.Errorf("Health JSON contains UUID-shaped string: %s", surf)
		}
	})

	t.Run("Result_HasNoExportedAnyField", func(t *testing.T) {
		// No exported field may be interface{}, any or []byte: each would be a
		// per-value leak channel.
		rt := reflect.TypeOf(core.Result{})
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if !f.IsExported() {
				continue
			}
			k := f.Type.Kind()
			if k == reflect.Interface {
				t.Errorf("core.Result.%s has interface type %v; values could leak through it", f.Name, f.Type)
			}
			if k == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8 {
				t.Errorf("core.Result.%s is []byte; raw values could leak through it", f.Name)
			}
		}
	})
}
