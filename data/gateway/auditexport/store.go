package auditexport

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ericx057/supercluster-dataplane/data/audit"
)

// Keyed by hex(tenant) so one tenant's prefix can never match another's.
type Store struct {
	cli    *clientv3.Client
	prefix string
	enc    audit.Encryptor
	Probe  func(ctx context.Context, sk Sink) error
}

func NewStore(cli *clientv3.Client, namespace string, enc audit.Encryptor) (*Store, error) {
	if cli == nil || enc == nil || enc.IsNoop() {
		return nil, errors.New("auditexport: store requires etcd and a real audit encryptor")
	}
	return &Store{cli: cli, enc: enc, prefix: strings.TrimRight(namespace, "/") + "/auditexport/"}, nil
}

func (s *Store) sinkKey(tenant, id string) string {
	return s.prefix + "sinks/" + hex.EncodeToString([]byte(tenant)) + "/" + id
}

func (s *Store) stateKey(tenant, id string) string {
	return s.prefix + "state/" + hex.EncodeToString([]byte(tenant)) + "/" + id
}

func (s *Store) tenantPrefix(kind, tenant string) string {
	if tenant == "" {
		return s.prefix + kind + "/"
	}
	return s.prefix + kind + "/" + hex.EncodeToString([]byte(tenant)) + "/"
}

// "" lists every tenant's sinks.
func (s *Store) Sinks(ctx context.Context, tenant string) ([]Sink, error) {
	resp, err := s.cli.Get(ctx, s.tenantPrefix("sinks", tenant), clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("auditexport: list sinks: %w", err)
	}
	out := make([]Sink, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var sk Sink
		if err := json.Unmarshal(kv.Value, &sk); err != nil {
			return nil, fmt.Errorf("auditexport: decode sink %s: %w", kv.Key, err)
		}
		out = append(out, sk)
	}
	return out, nil
}

// Any external ID on sk is ignored: existing IDs are kept, or a new one is minted.
func (s *Store) PutSink(ctx context.Context, sk Sink) (Sink, error) {
	if err := sk.Validate(); err != nil {
		return Sink{}, err
	}
	old, rev, err := s.getSink(ctx, sk.Tenant, sk.ID)
	switch {
	case err == nil:
		sk.ExternalID, sk.ExternalIDMinted, sk.PendingExternalID = old.ExternalID, old.ExternalIDMinted, old.PendingExternalID
	case !errors.Is(err, ErrNoSink):
		return Sink{}, err
	default:
		if sk.ExternalID, err = NewExternalID(); err != nil {
			return Sink{}, err
		}
		sk.ExternalIDMinted, sk.PendingExternalID = true, ""
	}
	if err := s.casSink(ctx, sk, rev); err != nil {
		return Sink{}, err
	}
	return sk, nil
}

var (
	ErrNoSink                = errors.New("auditexport: no such sink for this tenant")
	ErrNoPendingExternalID   = errors.New("auditexport: no pending external id; rotate first")
	ErrExternalIDNotAccepted = errors.New("auditexport: the role's trust policy does not accept the pending external id yet")
)

// Exports keep using the current ID until ConfirmExternalID.
func (s *Store) RotateExternalID(ctx context.Context, tenant, id string) (Sink, error) {
	sk, rev, err := s.getSink(ctx, tenant, id)
	if err != nil {
		return Sink{}, err
	}
	if sk.PendingExternalID, err = NewExternalID(); err != nil {
		return Sink{}, err
	}
	if err := s.casSink(ctx, sk, rev); err != nil {
		return Sink{}, err
	}
	return sk, nil
}

// Promotes the pending ID only if Probe succeeds and the sink is unchanged.
func (s *Store) ConfirmExternalID(ctx context.Context, tenant, id string) (Sink, error) {
	sk, rev, err := s.getSink(ctx, tenant, id)
	if err != nil {
		return Sink{}, err
	}
	if sk.PendingExternalID == "" {
		return Sink{}, ErrNoPendingExternalID
	}
	if s.Probe == nil {
		return Sink{}, errors.New("auditexport: no AWS probe configured to confirm an external id")
	}
	sk.ExternalID, sk.ExternalIDMinted, sk.PendingExternalID = sk.PendingExternalID, true, ""
	if err := s.Probe(ctx, sk); err != nil {
		return Sink{}, fmt.Errorf("%w: %v", ErrExternalIDNotAccepted, err)
	}
	if err := s.casSink(ctx, sk, rev); err != nil {
		return Sink{}, err
	}
	return sk, nil
}

func (s *Store) getSink(ctx context.Context, tenant, id string) (Sink, int64, error) {
	resp, err := s.cli.Get(ctx, s.sinkKey(tenant, id))
	if err != nil {
		return Sink{}, 0, fmt.Errorf("auditexport: get sink: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return Sink{}, 0, ErrNoSink
	}
	var sk Sink
	if err := json.Unmarshal(resp.Kvs[0].Value, &sk); err != nil {
		return Sink{}, 0, fmt.Errorf("auditexport: decode sink: %w", err)
	}
	return sk, resp.Kvs[0].ModRevision, nil
}

// rev 0 means the sink must still be absent.
func (s *Store) casSink(ctx context.Context, sk Sink, rev int64) error {
	k := s.sinkKey(sk.Tenant, sk.ID)
	b, err := json.Marshal(sk)
	if err != nil {
		return fmt.Errorf("auditexport: encode sink: %w", err)
	}
	txn, err := s.cli.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(k), "=", rev)).
		Then(clientv3.OpPut(k, string(b))).Commit()
	if err != nil {
		return fmt.Errorf("auditexport: put sink: %w", err)
	}
	if !txn.Succeeded {
		return errors.New("auditexport: sink changed while saving; retry")
	}
	return nil
}

func (s *Store) DeleteSink(ctx context.Context, tenant, id string) (bool, error) {
	sk := Sink{Tenant: tenant, ID: id}
	resp, err := s.cli.Txn(ctx).Then(
		clientv3.OpDelete(s.sinkKey(tenant, id)),
		clientv3.OpDelete(s.stateKey(tenant, id)),
		clientv3.OpDelete(s.deliveryKey(sk, "pending")),
		clientv3.OpDelete(s.deliveryKey(sk, "delivered")+"/", clientv3.WithPrefix()),
		clientv3.OpDelete(s.deliveryKey(sk, "chunks")+"/", clientv3.WithPrefix()),
	).Commit()
	if err != nil {
		return false, fmt.Errorf("auditexport: delete sink: %w", err)
	}
	return resp.Responses[0].GetResponseDeleteRange().Deleted > 0, nil
}

func (s *Store) State(ctx context.Context, tenant, id string) (State, int64, error) {
	resp, err := s.cli.Get(ctx, s.stateKey(tenant, id))
	if err != nil {
		return State{}, 0, fmt.Errorf("auditexport: get state: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return State{}, 0, nil
	}
	var st State
	if err := json.Unmarshal(resp.Kvs[0].Value, &st); err != nil {
		return State{}, 0, fmt.Errorf("auditexport: decode state: %w", err)
	}
	return st, resp.Kvs[0].ModRevision, nil
}

func (s *Store) States(ctx context.Context, tenant string) (map[string]State, error) {
	p := s.tenantPrefix("state", tenant)
	resp, err := s.cli.Get(ctx, p, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("auditexport: list states: %w", err)
	}
	out := make(map[string]State, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var st State
		if err := json.Unmarshal(kv.Value, &st); err != nil {
			return nil, fmt.Errorf("auditexport: decode state %s: %w", kv.Key, err)
		}
		out[strings.TrimPrefix(string(kv.Key), p)] = st
	}
	return out, nil
}

// A stale exporter or a deleted sink cannot rewind or revive the cursor.
func (s *Store) SaveState(ctx context.Context, sk Sink, st State, rev int64) (bool, error) {
	b, err := json.Marshal(st)
	if err != nil {
		return false, fmt.Errorf("auditexport: encode state: %w", err)
	}
	k := s.stateKey(sk.Tenant, sk.ID)
	resp, err := s.cli.Txn(ctx).If(
		clientv3.Compare(clientv3.ModRevision(k), "=", rev),
		clientv3.Compare(clientv3.CreateRevision(s.sinkKey(sk.Tenant, sk.ID)), ">", 0),
	).Then(clientv3.OpPut(k, string(b))).Commit()
	if err != nil {
		return false, fmt.Errorf("auditexport: save state: %w", err)
	}
	return resp.Succeeded, nil
}
