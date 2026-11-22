// Package auditexport copies each tenant's audit chain into the customer's
// own S3 bucket, at least once, through a role the customer grants us.
package auditexport

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

type Sink struct {
	ID         string `json:"id"`
	Tenant     string `json:"tenant"`
	Bucket     string `json:"bucket"`
	Prefix     string `json:"prefix,omitempty"`
	Region     string `json:"region"`
	RoleARN    string `json:"role_arn"`
	ExternalID string `json:"external_id"`
	// omitempty keeps pre-existing sinks' bytes, which the delivery fences compare, unchanged.
	ExternalIDMinted bool `json:"external_id_minted,omitempty"`
	// PendingExternalID replaces ExternalID once a confirm assumes the role with it.
	PendingExternalID string    `json:"pending_external_id,omitempty"`
	UpdatedAt         time.Time `json:"updated_at"`
	UpdatedBy         string    `json:"updated_by,omitempty"`
}

// Exported is the next sequence to send. LegacyExported counts sequences issued before
// stable record IDs; those records are replayed under new sequences.
type State struct {
	CursorVersion  int   `json:"cursor_version,omitempty"`
	LegacyExported int64 `json:"legacy_exported,omitempty"`
	// DeliveredPrefix counts leading source records already delivered; a
	// PositionedSource resumes there. Unused for other sources.
	DeliveredPrefix int64     `json:"delivered_prefix,omitempty"`
	Exported        int64     `json:"exported"`
	Total           int64     `json:"total"`
	LastExportAt    time.Time `json:"last_export_at,omitempty"`
	LastError       string    `json:"last_error,omitempty"`
	LastErrorAt     time.Time `json:"last_error_at,omitempty"`
	CheckedAt       time.Time `json:"checked_at,omitempty"`
}

var (
	sinkIDRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,63}$`)
	bucketRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	regionRe  = regexp.MustCompile(`^[a-z]{2}(-[a-z]+)+-[0-9]+$`)
	roleARNRe = regexp.MustCompile(`^arn:aws(-cn|-us-gov)?:iam::([0-9]{12}):role/[A-Za-z0-9+=,.@_/-]{1,512}$`)
	// roleARNAccountGroup indexes the 12-digit account id in a roleARNRe match.
	roleARNAccountGroup = 2
	prefixRe            = regexp.MustCompile(`^[A-Za-z0-9!_.'()/-]{0,512}$`)
)

// Every field is checked for wildcards before its own shape.
func (s Sink) Validate() error {
	for _, v := range []string{s.ID, s.Bucket, s.Prefix, s.Region, s.RoleARN} {
		if strings.ContainsAny(v, "*?") {
			return errors.New("wildcards (* or ?) are not allowed in an export sink")
		}
	}
	switch {
	case !sinkIDRe.MatchString(s.ID):
		return errors.New("sink id must be 2-64 characters of a-z, 0-9, _ and -")
	case strings.TrimSpace(s.Tenant) == "":
		return errors.New("sink has no tenant")
	case !bucketRe.MatchString(s.Bucket) || strings.Contains(s.Bucket, ".."):
		return fmt.Errorf("bucket %q is not a valid S3 bucket name", s.Bucket)
	case !regionRe.MatchString(s.Region):
		return fmt.Errorf("region %q is not an AWS region", s.Region)
	case !roleARNRe.MatchString(s.RoleARN):
		return errors.New("role_arn must be an IAM role ARN: arn:aws:iam::<account-id>:role/<name>")
	case !prefixRe.MatchString(s.Prefix) || strings.HasPrefix(s.Prefix, "/") ||
		strings.Contains(s.Prefix, "..") || strings.Contains(s.Prefix, "//"):
		return errors.New("prefix must be a relative S3 key prefix without '..' or '//'")
	}
	return nil
}

func NewExternalID() (string, error) {
	const externalIDBytes = 16
	b := make([]byte, externalIDBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("auditexport: external id: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// RoleAccount is the account the role lives in; the bucket must be owned by it.
func (s Sink) RoleAccount() string {
	if m := roleARNRe.FindStringSubmatch(s.RoleARN); m != nil {
		return m[roleARNAccountGroup]
	}
	return ""
}

// ObjectKey names one batch: <prefix>/<tenant>/<first>-<last>.jsonl, zero
// padded so keys sort in sequence order.
func ObjectKey(s Sink, first, last int64) string {
	name := fmt.Sprintf("%s/%020d-%020d.jsonl", url.PathEscape(s.Tenant), first, last)
	if p := strings.TrimRight(s.Prefix, "/"); p != "" {
		return p + "/" + name
	}
	return name
}
