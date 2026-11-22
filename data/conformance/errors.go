package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Deliberately narrow so an internal failure cannot be laundered as one of these.
var canonicalErrorCodes = []core.ErrorCode{
	core.INVALID_QUERY,
	core.SCHEMA_NOT_FOUND,
	core.SOURCE_UNAVAILABLE,
	core.PERMISSION_DENIED,
	core.FEATURE_DISABLED,
}

// Reserved canary target: every adapter must treat it as not found.
const notFoundCanaryTarget = "missing"

var uuidLikeRe = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

func runErrors(t *testing.T, s Suite) {
	t.Helper()

	t.Run("InvalidQuery_ReturnsCoreError", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		_, err := a.Query(context.Background(), conn, s.InvalidQuery)
		if err == nil {
			t.Fatal("InvalidQuery returned nil error")
		}
		if _, ok := err.(*core.Error); !ok {
			t.Fatalf("InvalidQuery returned %T, want *core.Error", err)
		}
	})

	t.Run("InvalidQuery_CodeIsCanonical", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		_, err := a.Query(context.Background(), conn, s.InvalidQuery)
		assertCoreError(t, err, canonicalErrorCodes...)
	})

	t.Run("UnknownTarget_MapsToCanonicalCode", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		q := s.ValidQuery
		q.Target = notFoundCanaryTarget
		_, err := a.Query(context.Background(), conn, q)
		assertCoreError(t, err,
			core.SCHEMA_NOT_FOUND,
			core.SCHEMA_OBJECT_GONE,
			core.INVALID_QUERY,
		)
	})

	t.Run("Errors_AreSanitised", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		q := s.ValidQuery
		q.Target = notFoundCanaryTarget
		q.Filter = core.FilterDoc{Root: core.FilterNode{
			Op:    core.FilterOpEq,
			Field: "id",
			Values: []core.FilterValue{
				core.NewStringFilterValue("550e8400-e29b-41d4-a716-446655440000"),
				core.NewStringFilterValue("alice@example.com"),
			},
		}}
		_, err := a.Query(context.Background(), conn, q)
		if err == nil {
			t.Fatal("expected error for missing target, got nil")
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
			if strings.Contains(surf, "alice@example.com") {
				t.Errorf("error surface leaked email value: %q", surf)
			}
			if uuidLikeRe.MatchString(surf) {
				t.Errorf("error surface leaked UUID-shaped value: %q", surf)
			}
		}
	})

	t.Run("Errors_PreserveCauseForUnwrap", func(t *testing.T) {
		a, conn := connectFresh(t, s)
		_, err := a.Query(context.Background(), conn, s.InvalidQuery)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		var ce *core.Error
		if !errors.As(err, &ce) {
			t.Fatalf("errors.As did not unwrap to *core.Error: %T", err)
		}
		if !errors.Is(err, ce) {
			t.Fatal("errors.Is(err, ce) is false; *core.Error.Is contract violated")
		}
		surface := ce.Error()
		if strings.Contains(strings.ToLower(surface), "raw cause") {
			t.Errorf("error surface contains raw cause string: %q", surface)
		}
	})
}
