package sdk

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type parityEntry struct {
	Code  int     `json:"code"`
	Label string  `json:"label"`
	Typed *string `json:"typed"`
}

func loadParityFixture(t *testing.T) []parityEntry {
	t.Helper()
	data, err := os.ReadFile("../parity_test/errorcodes.json")
	if err != nil {
		t.Fatalf("cannot read parity fixture: %v", err)
	}
	var entries []parityEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		t.Fatalf("cannot parse parity fixture: %v", err)
	}
	if len(entries) == 0 {
		t.Fatal("parity fixture is empty")
	}
	return entries
}

func TestParityFromError(t *testing.T) {
	t.Parallel()
	entries := loadParityFixture(t)

	for _, e := range entries {
		e := e
		t.Run(e.Label, func(t *testing.T) {
			t.Parallel()
			in := core.New(core.ErrorCode(e.Code), "parity_probe")
			out := FromError(in)
			if out == nil {
				t.Fatalf("code %d (%s): FromError returned nil, want non-nil", e.Code, e.Label)
			}

			if e.Typed == nil {
				if _, ok := out.(*ResultTooLarge); ok {
					t.Fatalf("code %d (%s): got *ResultTooLarge, want pass-through", e.Code, e.Label)
				}
				if _, ok := out.(*RateLimited); ok {
					t.Fatalf("code %d (%s): got *RateLimited, want pass-through", e.Code, e.Label)
				}
				if _, ok := out.(*Quarantined); ok {
					t.Fatalf("code %d (%s): got *Quarantined, want pass-through", e.Code, e.Label)
				}
				var ce *core.Error
				if !errors.As(out, &ce) {
					t.Fatalf("code %d (%s): pass-through is not a *core.Error", e.Code, e.Label)
				}
			} else {
				switch *e.Typed {
				case "ResultTooLarge":
					if _, ok := out.(*ResultTooLarge); !ok {
						t.Fatalf("code %d (%s): got %T, want *ResultTooLarge", e.Code, e.Label, out)
					}
				case "RateLimited":
					if _, ok := out.(*RateLimited); !ok {
						t.Fatalf("code %d (%s): got %T, want *RateLimited", e.Code, e.Label, out)
					}
				case "Quarantined":
					if _, ok := out.(*Quarantined); !ok {
						t.Fatalf("code %d (%s): got %T, want *Quarantined", e.Code, e.Label, out)
					}
				default:
					t.Fatalf("code %d (%s): fixture typed=%q is unknown to this harness", e.Code, e.Label, *e.Typed)
				}
			}
		})
	}
}
