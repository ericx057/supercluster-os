package federation

import "testing"

func TestClampLimit_ZeroIsCeiling(t *testing.T) {
	for in, want := range map[int]int{0: 50000, -1: 50000, 20: 20, 50000: 50000, 90000: 50000} {
		if got := clampLimit(in, 50000); got != want {
			t.Fatalf("clampLimit(%d)=%d want %d", in, got, want)
		}
	}
}
