package s3

import (
	"context"
	"strconv"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// The KMS key ARN is never surfaced, only its presence.
func (s *S3Adapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	sc, ok := conn.(*s3Connection)
	if !ok {
		return core.Schema{}, core.New(core.INVALID_QUERY, "s3_introspect_foreign_connection")
	}
	if sc.IsClosed() {
		return core.Schema{}, core.New(core.SOURCE_UNAVAILABLE, "s3_introspect_connection_closed")
	}

	s.mu.Lock()
	client := s.client
	cfg := s.cfg
	tenant := s.tenant
	source := s.sourceID
	s.mu.Unlock()

	if client == nil {
		return core.Schema{}, core.New(core.SOURCE_UNAVAILABLE, "s3_introspect_no_client")
	}

	// At most one driver call per bucket.
	type bucketPosture struct {
		sseMode           string
		kmsKeyARNPresent  bool
		objectLockEnabled bool
	}
	postures := make(map[string]bucketPosture, len(cfg.Buckets))

	for _, b := range cfg.Buckets {
		var p bucketPosture

		encOut, err := client.GetBucketEncryption(ctx, GetBucketEncryptionInput{Bucket: b})
		if err != nil {
			return core.Schema{}, s.errs.Wrap(err)
		}
		p.sseMode = encOut.SSEAlgorithm
		p.kmsKeyARNPresent = encOut.SSEKMSKeyID != ""

		lockOut, err := client.GetBucketObjectLockConfig(ctx, GetBucketObjectLockConfigInput{Bucket: b})
		if err != nil {
			return core.Schema{}, s.errs.Wrap(err)
		}
		p.objectLockEnabled = lockOut.Enabled

		postures[b] = p
	}

	objects := make([]core.SchemaObject, 0, len(cfg.Buckets)*len(cfg.AllowedPrefixes))
	for _, b := range cfg.Buckets {
		p := postures[b]
		for _, pref := range cfg.AllowedPrefixes {
			objects = append(objects, core.SchemaObject{
				Name: b + "/" + pref,
				Kind: "prefix",
				Columns: []core.SchemaColumn{
					{Name: "bucket", DataType: "string", Nullable: false},
					{Name: "prefix", DataType: "string", Nullable: false},
					{Name: "sse_mode", DataType: "string", Nullable: false},
					{Name: "kms_key_arn_present", DataType: "bool", Nullable: false},
					{Name: "object_lock_enabled", DataType: "bool", Nullable: false},
				},
			})
			_ = p
			_ = strconv.FormatBool(p.kmsKeyARNPresent)
		}
	}

	return core.Schema{
		TenantID:       tenant,
		SourceID:       source,
		AdapterID:      "s3",
		AdapterVersion: s.Version(),
		RefreshedAt:    time.Now().UTC(),
		Objects:        objects,
	}, nil
}
