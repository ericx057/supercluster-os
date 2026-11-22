package audit

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type collected []string

func (c *collected) add(i int, env Envelope) bool {
	*c = append(*c, fmt.Sprintf("%d:%s", i, env.Topic))
	return true
}

func pagedFrom(t *testing.T, read func(from, limit int, fn func(int, Envelope) bool) error, from, limit int) collected {
	t.Helper()
	var out collected
	for {
		n := len(out)
		if err := read(from+n, limit, out.add); err != nil {
			t.Fatal(err)
		}
		if len(out)-n < limit {
			return out
		}
	}
}

func writeInterleaved(t *testing.T, n int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "audit.log")
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	base := time.Date(2026, 10, 6, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		for _, tenant := range []string{"acme", "globex"} {
			if err := fs.Append(context.Background(), testEnv(tenant, fmt.Sprintf("%s-%d", tenant, i), base)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return path
}

func TestEachByTenantFromMatchesTheFullScan(t *testing.T) {
	path := writeInterleaved(t, 7)
	var full collected
	if err := EachByTenant(path, "acme", full.add); err != nil {
		t.Fatal(err)
	}
	for _, offs := range []*FileOffsets{nil, {}} {
		for _, limit := range []int{1, 2, 3, 7, 100} {
			for from := 0; from <= 8; from++ {
				got := pagedFrom(t, func(f, l int, fn func(int, Envelope) bool) error {
					n := 0
					return EachByTenantFrom(path, "acme", f, offs, func(i int, env Envelope) bool {
						n++
						return fn(i, env) && n < l
					})
				}, from, limit)
				want := full[min(from, len(full)):]
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("offsets=%v from=%d limit=%d: got %v, want %v", offs != nil, from, limit, got, want)
				}
			}
		}
	}
}

func TestEachByTenantFromSeeksToWhereItStopped(t *testing.T) {
	path := writeInterleaved(t, 4)
	offs := &FileOffsets{}
	n := 0
	if err := EachByTenantFrom(path, "acme", 0, offs, func(int, Envelope) bool { n++; return n < 2 }); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, 0); err != nil {
		t.Fatal(err)
	}
	f.Close()

	var got collected
	if err := EachByTenantFrom(path, "acme", 2, offs, got.add); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got) != "[2:acme-2 3:acme-3]" {
		t.Fatalf("resumed read = %v", got)
	}
	var fresh collected
	_ = EachByTenantFrom(path, "acme", 2, nil, fresh.add)
	if len(fresh) != 0 {
		t.Fatalf("a rescan read past the corrupted head: %v", fresh)
	}
}
