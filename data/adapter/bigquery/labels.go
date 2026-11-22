package bigquery

import (
	"sort"
	"strings"
)

const (
	labelKeyTenant = "tenant_id"
	labelKeyAgent  = "agent_id"
	labelKeyRole   = "role"
	// maxLabelLen is the GCP per-label key/value length cap.
	maxLabelLen = 63
	// maxLabels is the GCP per-resource label-count cap.
	maxLabels = 64
)

type labelCaller struct {
	TenantID string
	AgentID  string
	Role     string
}

// System labels win on key collision so extras cannot impersonate identity.
func buildLabels(c labelCaller, extra map[string]string) map[string]string {
	out := make(map[string]string, maxLabels)

	if v := sanitizeLabel(c.TenantID); v != "" {
		out[labelKeyTenant] = v
	}
	if v := sanitizeLabel(c.AgentID); v != "" {
		out[labelKeyAgent] = v
	}
	if v := sanitizeLabel(c.Role); v != "" {
		out[labelKeyRole] = v
	}

	if len(extra) == 0 {
		return out
	}

	// Sorted so cap truncation is deterministic.
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, rawKey := range keys {
		if len(out) >= maxLabels {
			break
		}
		key := sanitizeLabel(rawKey)
		if key == "" {
			continue
		}
		if _, occupied := out[key]; occupied {
			continue
		}
		out[key] = sanitizeLabel(extra[rawKey])
	}

	return out
}

// sanitizeLabel enforces GCP label rules: lowercase ASCII letters,
// digits, underscore, hyphen; truncated to 63 bytes.
func sanitizeLabel(s string) string {
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)

	// Per rune, so a multi-byte character collapses to one underscore.
	b := make([]byte, 0, len(lower))
	for _, r := range lower {
		var keep byte
		switch {
		case r >= 'a' && r <= 'z':
			keep = byte(r)
		case r >= '0' && r <= '9':
			keep = byte(r)
		case r == '_' || r == '-':
			keep = byte(r)
		default:
			keep = '_'
		}
		b = append(b, keep)
		if len(b) == maxLabelLen {
			break
		}
	}
	return string(b)
}
