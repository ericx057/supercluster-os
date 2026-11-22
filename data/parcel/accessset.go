package parcel

import (
	"bytes"
	"sort"
)

func (s AccessSet) Normalize() AccessSet {
	if len(s) == 0 {
		return AccessSet{}
	}

	type keyed struct {
		key []byte
		acc Access
	}
	entries := make([]keyed, len(s))
	for i, a := range s {
		entries[i] = keyed{key: accessKey(a), acc: a}
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})

	out := make(AccessSet, 0, len(entries))
	for i, e := range entries {
		if i > 0 && bytes.Equal(e.key, entries[i-1].key) {
			continue
		}
		out = append(out, e.acc)
	}
	return out
}

func Union(sets ...AccessSet) AccessSet {
	var all AccessSet
	for _, s := range sets {
		all = append(all, s...)
	}
	return all.Normalize()
}

func accessKey(a Access) []byte {
	b, err := a.canonical()
	if err != nil {
		panic(err)
	}
	return b
}
