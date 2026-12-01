package s3

import (
	"context"
	"errors"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type clock func() time.Time

// clientFn is called per check so a reconfigured client is seen.
func NewObjectLockChecker(clientFn func() Client, now clock) func(ctx context.Context, bucket, key string) error {
	return func(ctx context.Context, bucket, key string) error {
		c := clientFn()
		if c == nil {
			return core.New(core.INTERNAL_ERROR, "s3_lock_no_client")
		}

		out, err := c.HeadObject(ctx, HeadObjectInput{Bucket: bucket, Key: key})
		if err != nil {
			if errors.Is(err, ErrNoSuchKey) {
				return nil
			}
			// Fail closed: a flap misread as "no lock" could overwrite COMPLIANCE-retained data.
			return core.New(core.PERMISSION_DENIED, "s3_lock_check_failed")
		}

		// LegalHold blocks writes regardless of retention expiry.
		if out.ObjectLockLegalHold == "ON" {
			return core.New(core.PERMISSION_DENIED, "s3_lock_legal_hold")
		}

		if out.ObjectLockMode != "" && out.ObjectLockRetainUntil != nil {
			clock := now
			if clock == nil {
				clock = time.Now
			}
			if clock().Before(*out.ObjectLockRetainUntil) {
				switch out.ObjectLockMode {
				case "GOVERNANCE":
					return core.New(core.PERMISSION_DENIED, "s3_lock_governance_retained")
				case "COMPLIANCE":
					return core.New(core.PERMISSION_DENIED, "s3_lock_compliance_retained")
				default:
					return core.New(core.PERMISSION_DENIED, "s3_lock_unknown_mode")
				}
			}
		}

		return nil
	}
}
