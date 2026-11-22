package dispatcher

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const detachedWriteTimeout = 5 * time.Second

type EtcdIdempotency struct {
	kv        clientv3.KV
	lease     clientv3.Lease
	namespace string
	ttl       time.Duration
}

func NewEtcdIdempotency(cli *clientv3.Client, namespace string, ttl time.Duration) *EtcdIdempotency {
	if ttl <= 0 {
		ttl = DefaultIdempotencyTTL
	}
	return &EtcdIdempotency{kv: cli, lease: cli, namespace: namespace, ttl: ttl}
}

func (r *EtcdIdempotency) keyFor(tenant, key string) string {
	return r.namespace + "/idem/" + hex.EncodeToString([]byte(tenant)) + "/" + hex.EncodeToString([]byte(key))
}

// etcd leases are granted in whole seconds, so sub-second TTLs round up to one.
func (r *EtcdIdempotency) leaseTTLSeconds() int64 {
	return max(int64(r.ttl.Seconds()), 1)
}

func (r *EtcdIdempotency) Lookup(ctx context.Context, tenant, key string) (core.Result, bool, error) {
	if key == "" {
		return core.Result{}, false, nil
	}
	resp, err := r.kv.Get(ctx, r.keyFor(tenant, key))
	if err != nil {
		return core.Result{}, false, fmt.Errorf("EtcdIdempotency.Lookup: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return core.Result{}, false, nil
	}
	var res core.Result
	if err := json.Unmarshal(resp.Kvs[0].Value, &res); err != nil {
		return core.Result{}, false, fmt.Errorf("EtcdIdempotency.Lookup: unmarshal: %w", err)
	}
	return res, true, nil
}

func (r *EtcdIdempotency) Store(ctx context.Context, tenant, key string, result core.Result) {
	if key == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedWriteTimeout)
	defer cancel()
	grant, err := r.lease.Grant(ctx, r.leaseTTLSeconds())
	if err != nil {
		slog.Warn("EtcdIdempotency.Store: lease grant failed", "err", err)
		return
	}
	body, err := json.Marshal(result)
	if err != nil {
		slog.Warn("EtcdIdempotency.Store: marshal failed", "err", err)
		return
	}
	if _, err := r.kv.Put(ctx, r.keyFor(tenant, key), string(body), clientv3.WithLease(grant.ID)); err != nil {
		slog.Warn("EtcdIdempotency.Store: put failed", "err", err)
		return
	}
}

var _ IdempotencyRegistry = (*EtcdIdempotency)(nil)

type Reserver interface {
	Reserve(ctx context.Context, tenant, key string) (bool, error)
	Release(ctx context.Context, tenant, key string)
}

type ReservingEtcdIdempotency struct{ *EtcdIdempotency }

func (r *EtcdIdempotency) Reserving() *ReservingEtcdIdempotency {
	return &ReservingEtcdIdempotency{r}
}

func (r *ReservingEtcdIdempotency) reservationKey(tenant, key string) string {
	return r.namespace + "/idemresv/" + hex.EncodeToString([]byte(tenant)) + "/" + hex.EncodeToString([]byte(key))
}

func (r *ReservingEtcdIdempotency) Reserve(ctx context.Context, tenant, key string) (bool, error) {
	grant, err := r.lease.Grant(ctx, r.leaseTTLSeconds())
	if err != nil {
		return false, fmt.Errorf("EtcdIdempotency.Reserve: lease: %w", err)
	}
	reservation := r.reservationKey(tenant, key)
	resp, err := r.kv.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(reservation), "=", 0)).
		Then(clientv3.OpPut(reservation, "", clientv3.WithLease(grant.ID))).
		Commit()
	if err != nil {
		return false, fmt.Errorf("EtcdIdempotency.Reserve: %w", err)
	}
	if !resp.Succeeded {
		_, _ = r.lease.Revoke(ctx, grant.ID)
	}
	return resp.Succeeded, nil
}

func (r *ReservingEtcdIdempotency) Release(ctx context.Context, tenant, key string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedWriteTimeout)
	defer cancel()
	if _, err := r.kv.Delete(ctx, r.reservationKey(tenant, key)); err != nil {
		slog.Warn("EtcdIdempotency.Release: delete failed", "err", err)
	}
}

var _ Reserver = (*ReservingEtcdIdempotency)(nil)
