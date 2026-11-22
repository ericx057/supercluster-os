package policy

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"
)

type Publisher interface {
	Put(ctx context.Context, key string, value []byte) error
}

type OutboxSink interface {
	Emit(ctx context.Context, ev PolicyPublishedEvent) error
}

type AppliedSink interface {
	Emit(ctx context.Context, ev PolicyAppliedEvent) error
}

type PolicyPublishedEvent struct {
	Tenant      string
	Role        string
	SHA         string
	Version     string
	Operator    string
	PublishedAt time.Time
}

type PolicyAppliedEvent struct {
	Tenant    string
	Role      string
	SHA       string
	Version   string
	AppliedAt time.Time
}

// ErrInvalidIdentifier: identifiers must match ^[a-zA-Z0-9_-]{1,64}$ so they cannot
// traverse the durable key namespace.
var ErrInvalidIdentifier = errors.New("policy: invalid tenant or role identifier")

var identifierRE = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

func ValidateIdentifier(s string) error {
	if !identifierRE.MatchString(s) {
		return fmt.Errorf("%w: %q", ErrInvalidIdentifier, s)
	}
	return nil
}

// PublishPath refuses components that could escape /policy/data/.
func PublishPath(tenant, role string) (string, error) {
	if err := ValidateIdentifier(tenant); err != nil {
		return "", err
	}
	if err := ValidateIdentifier(role); err != nil {
		return "", err
	}
	return "/policy/data/" + tenant + "/" + role, nil
}

// On Publisher failure no outbox row is written.
func PublishBundle(ctx context.Context, pub Publisher, outbox OutboxSink, b *Bundle, signedBytes []byte, operator string) error {
	if pub == nil {
		return fmt.Errorf("policy: PublishBundle requires a publisher")
	}
	if b == nil {
		return fmt.Errorf("policy: PublishBundle requires a non-nil bundle")
	}
	path, err := PublishPath(b.Tenant, b.Role)
	if err != nil {
		return fmt.Errorf("policy: publish path: %w", err)
	}
	if err := pub.Put(ctx, path, signedBytes); err != nil {
		return fmt.Errorf("policy: publish %q: %w", path, err)
	}
	if outbox != nil {
		publishedAt := b.PublishedAt
		if publishedAt.IsZero() {
			publishedAt = time.Now().UTC()
		}
		ev := PolicyPublishedEvent{
			Tenant:      b.Tenant,
			Role:        b.Role,
			SHA:         hexSHA(b.SHA),
			Version:     b.Version,
			Operator:    operator,
			PublishedAt: publishedAt,
		}
		if err := outbox.Emit(ctx, ev); err != nil {
			return fmt.Errorf("policy: outbox emit: %w", err)
		}
	}
	return nil
}

func RecordApplied(ctx context.Context, sink AppliedSink, b *Bundle) error {
	if sink == nil {
		return nil
	}
	if b == nil {
		return fmt.Errorf("policy: RecordApplied requires a non-nil bundle")
	}
	ev := PolicyAppliedEvent{
		Tenant:    b.Tenant,
		Role:      b.Role,
		SHA:       hexSHA(b.SHA),
		Version:   b.Version,
		AppliedAt: time.Now().UTC(),
	}
	if err := sink.Emit(ctx, ev); err != nil {
		return fmt.Errorf("policy: applied emit: %w", err)
	}
	return nil
}
