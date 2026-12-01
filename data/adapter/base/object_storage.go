package base

import (
	"context"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const defaultListCap = 10000

// defaultStreamThreshold is in bytes; above it GET/PUT stream.
const defaultStreamThreshold int64 = 1 << 20

type ObjectStorageAdapter struct {
	*BaseAdapter
	driver       ObjectDriver
	prefixScope  PrefixScope
	encryption   EncryptionPolicy
	objectLock   ObjectLockPolicy
	egress       *EgressAccount
	listCap      int
	streamThresh int64
}

type ObjectDriver interface {
	Open(ctx context.Context, cfg core.ConnectionConfig) (core.Connection, error)
}

type objectStorageOpts struct {
	prefixScope  PrefixScope
	encryption   EncryptionPolicy
	objectLock   ObjectLockPolicy
	egress       *EgressAccount
	listCap      int
	streamThresh int64
}

type ObjectStorageOption func(*objectStorageOpts)

func WithPrefixScope(s PrefixScope) ObjectStorageOption {
	return func(o *objectStorageOpts) {
		o.prefixScope = s
	}
}

func WithEncryptionPolicy(e EncryptionPolicy) ObjectStorageOption {
	return func(o *objectStorageOpts) {
		o.encryption = e
	}
}

func WithObjectLockPolicy(l ObjectLockPolicy) ObjectStorageOption {
	return func(o *objectStorageOpts) {
		o.objectLock = l
	}
}

// WithListCap: non-positive values fall back to defaultListCap.
func WithListCap(n int) ObjectStorageOption {
	return func(o *objectStorageOpts) {
		if n > 0 {
			o.listCap = n
		}
	}
}

// WithObjectStreamThreshold: non-positive values fall back to defaultStreamThreshold.
func WithObjectStreamThreshold(n int64) ObjectStorageOption {
	return func(o *objectStorageOpts) {
		if n > 0 {
			o.streamThresh = n
		}
	}
}

// WithEgressObserver: without it egress bytes are counted but no event is emitted.
func WithEgressObserver(obs Observer) ObjectStorageOption {
	return func(o *objectStorageOpts) {
		o.egress.AttachObserver(obs)
	}
}

// NewObjectStorageAdapter returns nil if either argument is nil.
func NewObjectStorageAdapter(b *BaseAdapter, driver ObjectDriver, opts ...ObjectStorageOption) *ObjectStorageAdapter {
	if b == nil || driver == nil {
		return nil
	}
	cfg := objectStorageOpts{
		listCap:      defaultListCap,
		streamThresh: defaultStreamThreshold,
		egress:       NewEgressAccount(),
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return &ObjectStorageAdapter{
		BaseAdapter:  b,
		driver:       driver,
		prefixScope:  cfg.prefixScope,
		encryption:   cfg.encryption,
		objectLock:   cfg.objectLock,
		egress:       cfg.egress,
		listCap:      cfg.listCap,
		streamThresh: cfg.streamThresh,
	}
}

func (o *ObjectStorageAdapter) Driver() ObjectDriver { return o.driver }

func (o *ObjectStorageAdapter) PrefixScope() PrefixScope { return o.prefixScope }

func (o *ObjectStorageAdapter) EncryptionPolicy() EncryptionPolicy { return o.encryption }

func (o *ObjectStorageAdapter) ObjectLockPolicy() ObjectLockPolicy { return o.objectLock }

func (o *ObjectStorageAdapter) Egress() *EgressAccount { return o.egress }

func (o *ObjectStorageAdapter) ListCap() int { return o.listCap }

func (o *ObjectStorageAdapter) StreamThreshold() int64 { return o.streamThresh }

// Gate rejects unknown ops before the prefix check. Encryption and object-lock checks apply
// to writes only; the lock check runs last because it may issue a HeadObject.
func (o *ObjectStorageAdapter) Gate(ctx context.Context, bucket, key, op string) error {
	if !isKnownOp(op) {
		return core.New(core.INVALID_QUERY, "object_storage_gate_unknown_op")
	}

	if err := o.prefixScope.Check(bucket, key); err != nil {
		return err
	}

	if isReadOp(op) {
		return nil
	}

	if err := o.encryption.CheckWrite(); err != nil {
		return err
	}

	return o.objectLock.CheckWrite(ctx, bucket, key)
}

func isKnownOp(op string) bool {
	switch op {
	case "get", "list", "head", "put", "delete", "copy":
		return true
	default:
		return false
	}
}

// isReadOp: callers must validate op with isKnownOp first.
func isReadOp(op string) bool {
	switch op {
	case "get", "list", "head":
		return true
	default:
		return false
	}
}

type scopeEntry struct {
	bucket string
	prefix string // trailing slash guaranteed
}

// PrefixScope is enforced before any driver call.
type PrefixScope struct {
	allowed []scopeEntry
}

// PrefixSpec is the caller-facing input to NewPrefixScope. Prefix must
// be canonical: no leading slash, must end with '/', no '..', no null.
type PrefixSpec struct {
	Bucket string
	Prefix string
}

// NewPrefixScope returns INVALID_QUERY when any entry is malformed or the list is empty.
func NewPrefixScope(allowed []PrefixSpec) (PrefixScope, error) {
	if len(allowed) == 0 {
		return PrefixScope{}, core.New(core.INVALID_QUERY, "object_storage_prefix_scope_empty")
	}
	entries := make([]scopeEntry, 0, len(allowed))
	for _, spec := range allowed {
		canonical, err := canonicalObjectPrefix(spec.Prefix)
		if err != nil {
			return PrefixScope{}, err
		}
		entries = append(entries, scopeEntry{bucket: spec.Bucket, prefix: canonical})
	}
	return PrefixScope{allowed: entries}, nil
}

func (p PrefixScope) Check(bucket, key string) error {
	if hasObjectKeyTraversal(key) {
		return core.New(core.PERMISSION_DENIED, "object_storage_prefix_denied")
	}
	for _, e := range p.allowed {
		if e.bucket == bucket && strings.HasPrefix(key, e.prefix) {
			return nil
		}
	}
	return core.New(core.PERMISSION_DENIED, "object_storage_prefix_denied")
}

func hasObjectKeyTraversal(key string) bool {
	if strings.ContainsRune(key, '\x00') || strings.Contains(strings.ToLower(key), "%25") {
		return true
	}
	if hasDotDotSegment(key) {
		return true
	}
	unescaped, err := url.PathUnescape(key)
	if err != nil {
		return true
	}
	return hasDotDotSegment(unescaped)
}

func hasDotDotSegment(s string) bool {
	for _, seg := range strings.FieldsFunc(s, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == ".." {
			return true
		}
	}
	return false
}

func canonicalObjectPrefix(raw string) (string, error) {
	p := strings.TrimSpace(raw)

	if p == "" {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_empty")
	}

	if strings.ContainsRune(p, '\x00') {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_invalid")
	}

	if strings.HasPrefix(p, "/") {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_invalid")
	}

	// Reject %25 before decoding: %252E survives one decode as %2E, and a later SDK
	// decode could turn it into ".".
	if strings.Contains(p, "%25") {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_invalid")
	}

	decoded, err := url.PathUnescape(p)
	if err != nil {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_invalid")
	}

	if strings.ContainsRune(decoded, '\x00') {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_invalid")
	}

	if strings.Contains(decoded, "..") || strings.Contains(p, "..") {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_traversal")
	}

	// A trailing slash keeps "data/" from matching "data-export/".
	if !strings.HasSuffix(p, "/") {
		return "", core.New(core.INVALID_QUERY, "object_storage_prefix_missing_trailing_slash")
	}

	return p, nil
}

// EncryptionPolicy coerces SSE; restricted sources require KMS.
type EncryptionPolicy struct {
	restricted bool
	sseMode    string // "sse-s3" | "sse-kms" | "sse-c"
	kmsKeyARN  string
}

func NewEncryptionPolicy(restricted bool, sseMode, kmsKeyARN string) (EncryptionPolicy, error) {
	if restricted {
		if sseMode != "sse-kms" || kmsKeyARN == "" {
			return EncryptionPolicy{}, core.New(
				core.PERMISSION_DENIED,
				"object_storage_restricted_requires_kms",
			)
		}
	}
	return EncryptionPolicy{
		restricted: restricted,
		sseMode:    sseMode,
		kmsKeyARN:  kmsKeyARN,
	}, nil
}

func (e EncryptionPolicy) CheckWrite() error {
	if e.restricted {
		if e.sseMode != "sse-kms" || e.kmsKeyARN == "" {
			return core.New(
				core.PERMISSION_DENIED,
				"object_storage_restricted_requires_kms",
			)
		}
	}
	return nil
}

// LockChecker must return nil for a missing object: the lock applies only to existing objects.
type LockChecker func(ctx context.Context, bucket, key string) error

type ObjectLockPolicy struct {
	Checker LockChecker
}

// CheckWrite: a nil Checker enforces no lock.
func (l ObjectLockPolicy) CheckWrite(ctx context.Context, bucket, key string) error {
	if l.Checker == nil {
		return nil
	}
	return l.Checker(ctx, bucket, key)
}

// EgressAccount counts bytes per (tenant, source) and is safe for concurrent use.
type EgressAccount struct {
	counters sync.Map                 // key = "tenant|source", value = *atomic.Int64
	observer atomic.Pointer[Observer] // nil pointer = no emit
}

func NewEgressAccount() *EgressAccount {
	return &EgressAccount{}
}

func (e *EgressAccount) Record(tenant, source string, bytes int64) {
	key := tenant + "|" + source
	val, _ := e.counters.LoadOrStore(key, &atomic.Int64{})
	counter := val.(*atomic.Int64)
	counter.Add(bytes)

	if obsPtr := e.observer.Load(); obsPtr != nil {
		(*obsPtr).Log(context.Background(), LogLevelInfo, "data_egress", map[string]string{
			"tenant": tenant,
			"source": source,
			"bytes":  strconv.FormatInt(bytes, 10),
			"op":     "record",
		})
	}
}

// Snapshot returns a copy keyed by "tenant|source".
func (e *EgressAccount) Snapshot() map[string]int64 {
	out := make(map[string]int64)
	e.counters.Range(func(k, v any) bool {
		out[k.(string)] = v.(*atomic.Int64).Load()
		return true
	})
	return out
}

// AttachObserver(nil) is a no-op.
func (e *EgressAccount) AttachObserver(o Observer) {
	if o == nil {
		return
	}
	e.observer.Store(&o)
}
