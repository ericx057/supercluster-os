package result

import "testing"

func TestStageNames_AreUnique(t *testing.T) {
	t.Parallel()

	names := []string{
		StageNameRedactor,
		StageNameScrubber,
		StageNameRowFilter,
		StageNameLimiter,
		StageNameHasher,
	}

	seen := map[string]struct{}{}
	for _, n := range names {
		if n == "" {
			t.Errorf("empty stage-name constant in set")
			continue
		}
		if _, dup := seen[n]; dup {
			t.Errorf("stage name %q is not unique", n)
		}
		seen[n] = struct{}{}
	}

	if len(seen) != len(names) {
		t.Errorf("stage name set has %d unique entries, want %d", len(seen), len(names))
	}
}
