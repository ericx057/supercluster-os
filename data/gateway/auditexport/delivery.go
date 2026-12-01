package auditexport

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// pendingBatch is persisted before S3 receives anything, so a restart or a
// changed index order cannot assign an existing record a different sequence.
type pendingBatch struct {
	IDs        []string `json:"ids"`
	Body       []byte   `json:"body"`
	First      int64    `json:"first"`
	Last       int64    `json:"last"`
	Total      int64    `json:"total"`
	BodyHash   string   `json:"body_hash,omitempty"`
	Chunks     int      `json:"chunks,omitempty"`
	Generation int64    `json:"generation,omitempty"`
	WrappedDEK []byte   `json:"wrapped_dek"`
}

const pendingChunkSize = 512 * 1024

func (s *Store) chunkPrefix(sk Sink, p pendingBatch) string {
	return fmt.Sprintf("%s/%d/%s/", s.deliveryKey(sk, "chunks"), p.Generation, p.BodyHash)
}

func (s *Store) chunkKey(sk Sink, p pendingBatch, index int) string {
	return fmt.Sprintf("%s%08d", s.chunkPrefix(sk, p), index)
}

func (s *Store) deliveryKey(sk Sink, kind string) string {
	return s.prefix + kind + "/" + strings.TrimPrefix(s.stateKey(sk.Tenant, sk.ID), s.prefix+"state/")
}

func (s *Store) pending(ctx context.Context, sk Sink) (*pendingBatch, int64, error) {
	resp, err := s.cli.Get(ctx, s.deliveryKey(sk, "pending"))
	if err != nil {
		return nil, 0, err
	}
	if len(resp.Kvs) == 0 {
		return nil, 0, nil
	}
	var p pendingBatch
	if err := json.Unmarshal(resp.Kvs[0].Value, &p); err != nil {
		return nil, 0, err
	}
	if p.Chunks > 0 {
		for i := 0; i < p.Chunks; i++ {
			chunk, err := s.cli.Get(ctx, s.chunkKey(sk, p, i))
			if err != nil {
				return nil, 0, err
			}
			if len(chunk.Kvs) != 1 {
				return nil, 0, fmt.Errorf("auditexport: pending chunk %d missing", i)
			}
			p.Body = append(p.Body, chunk.Kvs[0].Value...)
		}
		if fmt.Sprintf("%x", sha256.Sum256(p.Body)) != p.BodyHash {
			return nil, 0, fmt.Errorf("auditexport: pending body digest mismatch")
		}
	}
	plain, err := s.enc.DecryptEvent(ctx, sk.Tenant, p.Body, p.WrappedDEK)
	if err != nil {
		return nil, 0, fmt.Errorf("auditexport: decrypt pending body: %w", err)
	}
	p.Body = plain
	return &p, resp.Kvs[0].ModRevision, nil
}

// Never pruned: the GSI may reveal arbitrarily late older records.
func (s *Store) delivered(ctx context.Context, sk Sink) (map[string]bool, error) {
	r, err := s.cli.Get(ctx, s.deliveryKey(sk, "delivered")+"/", clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool)
	for _, kv := range r.Kvs {
		var ids []string
		if err := json.Unmarshal(kv.Value, &ids); err != nil {
			return nil, err
		}
		for _, id := range ids {
			seen[id] = true
		}
	}
	return seen, nil
}

func (s *Store) reserve(ctx context.Context, sk Sink, p pendingBatch, stateRev int64) (pendingBatch, int64, error) {
	sinkValue, err := json.Marshal(sk)
	if err != nil {
		return p, 0, err
	}
	ciphertext, wrapped, err := s.enc.EncryptEvent(ctx, sk.Tenant, p.Body)
	if err != nil {
		return p, 0, fmt.Errorf("auditexport: encrypt pending body: %w", err)
	}
	p.WrappedDEK = wrapped
	manifest := p
	manifest.Body = ciphertext
	if len(ciphertext) > pendingChunkSize {
		// Generation fences delete/recreate: cleanup of an old reservation
		// cannot remove a new sink's identical content-addressed chunks.
		sink, err := s.cli.Get(ctx, s.sinkKey(sk.Tenant, sk.ID))
		if err != nil {
			return p, 0, err
		}
		if len(sink.Kvs) != 1 || string(sink.Kvs[0].Value) != string(sinkValue) {
			return p, 0, fmt.Errorf("auditexport: sink changed before reservation")
		}
		p.Generation = sink.Kvs[0].CreateRevision
		p.BodyHash = fmt.Sprintf("%x", sha256.Sum256(ciphertext))
		p.Chunks = (len(ciphertext) + pendingChunkSize - 1) / pendingChunkSize
		for i := 0; i < p.Chunks; i++ {
			end := min((i+1)*pendingChunkSize, len(ciphertext))
			if _, err := s.cli.Put(ctx, s.chunkKey(sk, p, i), string(ciphertext[i*pendingChunkSize:end])); err != nil {
				_, _ = s.cli.Delete(context.WithoutCancel(ctx), s.chunkPrefix(sk, p), clientv3.WithPrefix())
				return p, 0, err
			}
		}
		manifest = p
		manifest.Body = nil
	}
	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		if p.Chunks > 0 {
			_, _ = s.cli.Delete(context.WithoutCancel(ctx), s.chunkPrefix(sk, p), clientv3.WithPrefix())
		}
		return p, 0, err
	}
	pendingKey := s.deliveryKey(sk, "pending")
	checks := []clientv3.Cmp{
		clientv3.Compare(clientv3.ModRevision(s.stateKey(sk.Tenant, sk.ID)), "=", stateRev),
		clientv3.Compare(clientv3.Value(s.sinkKey(sk.Tenant, sk.ID)), "=", string(sinkValue)),
		clientv3.Compare(clientv3.CreateRevision(pendingKey), "=", 0),
	}
	if p.Generation > 0 {
		checks = append(checks, clientv3.Compare(clientv3.CreateRevision(s.sinkKey(sk.Tenant, sk.ID)), "=", p.Generation))
	}
	txn, err := s.cli.Txn(ctx).If(checks...).Then(clientv3.OpPut(pendingKey, string(manifestJSON))).Commit()
	if err != nil {
		if p.Chunks > 0 {
			_, _ = s.cli.Delete(context.WithoutCancel(ctx), s.chunkPrefix(sk, p), clientv3.WithPrefix())
		}
		return p, 0, err
	}
	if !txn.Succeeded {
		if p.Chunks > 0 {
			_, _ = s.cli.Delete(context.WithoutCancel(ctx), s.chunkPrefix(sk, p), clientv3.WithPrefix())
		}
		return p, 0, fmt.Errorf("auditexport: state or pending batch changed")
	}
	return p, txn.Header.Revision, nil
}

func (s *Store) complete(ctx context.Context, sk Sink, st State, stateRev, pendingRev int64, p pendingBatch) (bool, error) {
	b, err := json.Marshal(st)
	if err != nil {
		return false, err
	}
	sinkValue, err := json.Marshal(sk)
	if err != nil {
		return false, err
	}
	ids, err := json.Marshal(p.IDs)
	if err != nil {
		return false, err
	}
	ops := []clientv3.Op{
		clientv3.OpPut(s.stateKey(sk.Tenant, sk.ID), string(b)),
		clientv3.OpPut(fmt.Sprintf("%s/%020d", s.deliveryKey(sk, "delivered"), p.First), string(ids)),
		clientv3.OpDelete(s.deliveryKey(sk, "pending")),
	}
	if p.Chunks > 0 {
		ops = append(ops, clientv3.OpDelete(s.chunkPrefix(sk, p), clientv3.WithPrefix()))
	}
	r, err := s.cli.Txn(ctx).If(
		clientv3.Compare(clientv3.ModRevision(s.stateKey(sk.Tenant, sk.ID)), "=", stateRev),
		clientv3.Compare(clientv3.ModRevision(s.deliveryKey(sk, "pending")), "=", pendingRev),
		clientv3.Compare(clientv3.Value(s.sinkKey(sk.Tenant, sk.ID)), "=", string(sinkValue)),
	).Then(ops...).Commit()
	if err != nil {
		return false, err
	}
	return r.Succeeded, nil
}
