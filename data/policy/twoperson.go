package policy

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// RestrictedTag is matched case-insensitively.
const RestrictedTag = "RESTRICTED"

// SignoffExpiry bounds the window between the first and second signer.
const SignoffExpiry = 1 * time.Hour

// ErrNoTagResolver lets startup paths fail closed when a resolver is mandatory.
var ErrNoTagResolver = errors.New("policy: nil tag resolver — RESTRICTED scope cannot be checked")

const (
	signoffStatePending  = "pending"
	signoffStateComplete = "complete"
)

var ErrInvalidTimestamp = errors.New("policy: invalid timestamp (zero time)")

type TagResolver interface {
	Tag(schema, table, column string) string
}

// RecordSecondSign sets State and CompletedAt on success.
type SignoffState struct {
	Tenant       string
	Role         string
	BundleSHA    string // hex
	FirstSigner  string
	SecondSigner string
	CreatedAt    time.Time
	CompletedAt  time.Time
	State        string // "pending", "complete", "expired"
}

type SignoffCompletedEvent struct {
	Tenant       string
	Role         string
	BundleSHA    string
	FirstSigner  string
	SecondSigner string
	CompletedAt  time.Time
}

type SignoffSink interface {
	OnSignoffCompleted(ctx context.Context, ev SignoffCompletedEvent) error
}

func NewSignoffState(tenant, role, bundleSHA, firstSigner string, now time.Time) *SignoffState {
	return &SignoffState{
		Tenant:      tenant,
		Role:        role,
		BundleSHA:   bundleSHA,
		FirstSigner: firstSigner,
		CreatedAt:   now,
		State:       signoffStatePending,
	}
}

// RecordSecondSign requires a different operator within SignoffExpiry; errors leave
// the state untouched.
func RecordSecondSign(ctx context.Context, state *SignoffState, operator string, now time.Time, sink SignoffSink) error {
	if state == nil {
		return fmt.Errorf("policy: RecordSecondSign requires a non-nil state")
	}
	if operator == "" {
		return fmt.Errorf("policy: RecordSecondSign requires a non-empty operator")
	}
	if now.IsZero() {
		return ErrInvalidTimestamp
	}
	if state.State != signoffStatePending {
		return fmt.Errorf("policy: signoff state %q is not pending", state.State)
	}
	if operator == state.FirstSigner {
		return fmt.Errorf("policy: second signer %q must differ from first signer", operator)
	}
	if now.After(state.CreatedAt.Add(SignoffExpiry)) {
		return fmt.Errorf("policy: second sign past expiry (created %s, now %s, window %s)",
			state.CreatedAt, now, SignoffExpiry)
	}
	if sink != nil {
		ev := SignoffCompletedEvent{
			Tenant:       state.Tenant,
			Role:         state.Role,
			BundleSHA:    state.BundleSHA,
			FirstSigner:  state.FirstSigner,
			SecondSigner: operator,
			CompletedAt:  now,
		}
		if err := sink.OnSignoffCompleted(ctx, ev); err != nil {
			return fmt.Errorf("policy: signoff sink: %w", err)
		}
	}
	state.SecondSigner = operator
	state.CompletedAt = now
	state.State = signoffStateComplete
	return nil
}

// RequireTwoPerson returns false for a nil resolver or bundle without validating;
// check ErrNoTagResolver where validation is mandatory.
func RequireTwoPerson(b *Bundle, resolver TagResolver) bool {
	if b == nil || resolver == nil {
		return false
	}
	for _, ap := range b.Policy.Agents {
		for _, sp := range ap.Sources {
			for _, rule := range sp.Operations {
				if rule.Schema == "" {
					continue
				}
				cols := collectColumns(rule)
				for _, tbl := range rule.Tables {
					if tbl == "" {
						continue
					}
					for _, col := range cols {
						tag := resolver.Tag(rule.Schema, tbl, col)
						if strings.EqualFold(tag, RestrictedTag) {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func collectColumns(rule OperationRule) []string {
	seen := make(map[string]struct{})
	var out []string
	if rule.Columns != nil {
		for _, c := range rule.Columns.Include {
			if _, ok := seen[c]; !ok {
				seen[c] = struct{}{}
				out = append(out, c)
			}
		}
		for _, c := range rule.Columns.Exclude {
			if _, ok := seen[c]; !ok {
				seen[c] = struct{}{}
				out = append(out, c)
			}
		}
	}
	for _, c := range rule.RedactResponse {
		if _, ok := seen[c]; !ok {
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	for _, c := range rule.FiltersRequired {
		if _, ok := seen[c]; !ok {
			seen[c] = struct{}{}
			out = append(out, c)
		}
	}
	return out
}
