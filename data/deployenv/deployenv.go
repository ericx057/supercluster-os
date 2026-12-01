// Package deployenv reports whether SUPERCLUSTER_ENV names a production deployment.
package deployenv

import "strings"

// IsProduction matches "production" or "prod" exactly after normalisation,
// never a prefix or substring: "preproduction" stays non-production.
func IsProduction(raw string) bool {
	switch strings.ToLower(normalise(raw)) {
	case "production", "prod":
		return true
	}
	return false
}

// normalise strips edge-only whitespace, BOM and zero-width marks, and one
// matched quote pair, so it never turns one environment name into another.
func normalise(raw string) string {
	s := trimEdgeSpaceAndZeroWidth(raw)
	if len(s) >= 2 {
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			s = trimEdgeSpaceAndZeroWidth(s[1 : len(s)-1])
		}
	}
	return s
}

func trimEdgeSpaceAndZeroWidth(raw string) string {
	const zeroWidth = "\ufeff\u200b"
	s := raw
	for {
		before := s
		s = strings.TrimSpace(s)
		s = strings.Trim(s, zeroWidth)
		if s == before {
			return s
		}
	}
}
