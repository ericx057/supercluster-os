package policy

import (
	"sort"
	"strings"
)

// resultKeyPins are caller attributes the result-cache key already fixes. agent_id
// is absent: agents under one role share an entry.
var resultKeyPins = map[string]bool{
	"tenant_id": true,
	"role":      true,
	"region":    true,
}

type ResultCacheScope struct {
	// Cacheable is false when any rule carries constraints or approval_required: CEL
	// reads state no request-shaped key can capture.
	Cacheable bool

	// A key omitting PinCallerAttrs serves one caller's filtered rows to another.
	PinCallerAttrs []string
}

// ResultCacheScope scans every role rather than resolving the caller's: over-reporting
// only narrows a key, while drift would leak data. O(rules) per federated read.
func (p Policy) ResultCacheScope() ResultCacheScope {
	out := ResultCacheScope{Cacheable: true}
	pins := map[string]bool{}

	scanRules := func(ap AgentPolicy) {
		for _, src := range ap.Sources {
			for _, op := range src.Operations {
				// A live grant is uncacheable too: a cache hit skips the gate and would outlive the grant.
				if len(op.Constraints) > 0 || len(op.ApprovalRequired) > 0 || op.GrantID != "" {
					out.Cacheable = false
				}
				if op.RowFilter != "" {
					collectCallerRefs(op.RowFilter, pins)
				}
			}
		}
	}
	for _, ap := range p.Agents {
		scanRules(ap)
	}
	if p.Defaults != nil {
		scanRules(*p.Defaults)
	}

	for attr := range pins {
		if !resultKeyPins[attr] {
			out.PinCallerAttrs = append(out.PinCallerAttrs, attr)
		}
	}
	sort.Strings(out.PinCallerAttrs)
	return out
}

// Textual on purpose: it must not fail or miss; over-reporting only costs sharing.
func collectCallerRefs(expr string, into map[string]bool) {
	const marker = "caller."
	for rest := expr; ; {
		j := strings.Index(rest, marker)
		if j < 0 {
			return
		}
		// rest advances past the marker, so a malformed reference
		// (end == 0) still terminates the loop.
		rest = rest[j+len(marker):]
		end := 0
		for end < len(rest) && isIdentByte(rest[end]) {
			end++
		}
		if end > 0 {
			into[rest[:end]] = true
		}
	}
}

func isIdentByte(b byte) bool {
	return b == '_' ||
		(b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9')
}
