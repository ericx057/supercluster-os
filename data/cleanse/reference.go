package cleanse

import (
	"strings"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type ReferenceResolver interface {
	Resolve(setID, value string) (canonical string, ok bool, err error)
	Has(setID string) bool
}

type referenceSet map[string]string

type MemoryReferenceRegistry struct {
	mu   sync.RWMutex
	sets map[string]referenceSet
}

func NewReferenceRegistry() *MemoryReferenceRegistry {
	return &MemoryReferenceRegistry{sets: builtinSets()}
}

func normalizeAlias(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

func (r *MemoryReferenceRegistry) Has(setID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.sets[setID]
	return ok
}

func (r *MemoryReferenceRegistry) Resolve(setID, value string) (string, bool, error) {
	r.mu.RLock()
	set, ok := r.sets[setID]
	r.mu.RUnlock()
	if !ok {
		return "", false, core.New(core.CLEANSE_RULE_INVALID, "cleanse: unknown reference set")
	}
	canonical, ok := set[normalizeAlias(value)]
	if !ok {
		return "", false, nil
	}
	return canonical, true, nil
}

func (r *MemoryReferenceRegistry) Register(setID string, aliasToCanonical map[string]string) {
	set := make(referenceSet, len(aliasToCanonical))
	for alias, canonical := range aliasToCanonical {
		set[normalizeAlias(alias)] = canonical
	}
	r.mu.Lock()
	r.sets[setID] = set
	r.mu.Unlock()
}

func builtinSets() map[string]referenceSet {
	return map[string]referenceSet{
		"iso_3166_alpha2": {
			"us": "US", "usa": "US", "united states": "US", "u.s.": "US",
			"ca": "CA", "canada": "CA",
			"gb": "GB", "uk": "GB", "united kingdom": "GB",
			"de": "DE", "germany": "DE",
			"fr": "FR", "france": "FR",
			"jp": "JP", "japan": "JP",
		},
		"iso_4217": {
			"usd": "USD", "us dollar": "USD", "dollar": "USD",
			"eur": "EUR", "euro": "EUR",
			"gbp": "GBP", "pound": "GBP",
			"jpy": "JPY", "yen": "JPY",
		},
		"iso_639_1": {
			"en": "en", "english": "en",
			"fr": "fr", "french": "fr",
			"de": "de", "german": "de",
			"ja": "ja", "japanese": "ja",
		},
	}
}
