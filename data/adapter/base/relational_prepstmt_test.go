package base_test

import (
	"sync"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func TestRelational_PrepStmt_CachesByTemplate(t *testing.T) {
	t.Parallel()
	r := base.NewPrepStmtRegistry(16)

	h1 := "stmt-handle-1"
	r.Set("conn-A", "SELECT 1", h1)

	got, ok := r.Get("conn-A", "SELECT 1")
	if !ok {
		t.Fatal("Get returned !ok after Set for (conn-A, SELECT 1)")
	}
	if got != h1 {
		t.Errorf("Get returned %v, want %v", got, h1)
	}

	_, ok = r.Get("conn-B", "SELECT 1")
	if ok {
		t.Error("Get returned ok for (conn-B, SELECT 1) without a prior Set")
	}

	_, ok = r.Get("conn-A", "SELECT 2")
	if ok {
		t.Error("Get returned ok for (conn-A, SELECT 2) without a prior Set")
	}
}

func TestRelational_PrepStmt_EvictsOnConnClose(t *testing.T) {
	t.Parallel()
	r := base.NewPrepStmtRegistry(16)
	r.Set("conn-A", "SELECT 1", "h1")
	r.Set("conn-A", "SELECT 2", "h2")
	r.Set("conn-B", "SELECT 1", "h3")

	r.DropConn("conn-A")

	if _, ok := r.Get("conn-A", "SELECT 1"); ok {
		t.Error("Get for dropped conn returned ok")
	}
	if _, ok := r.Get("conn-A", "SELECT 2"); ok {
		t.Error("Get for dropped conn returned ok on second template")
	}
	got, ok := r.Get("conn-B", "SELECT 1")
	if !ok || got != "h3" {
		t.Errorf("DropConn for conn-A leaked into conn-B: ok=%v got=%v", ok, got)
	}
}

func TestRelational_PrepStmt_BoundsPerConn(t *testing.T) {
	t.Parallel()
	r := base.NewPrepStmtRegistry(3)
	r.Set("conn-A", "q1", "h1")
	r.Set("conn-A", "q2", "h2")
	r.Set("conn-A", "q3", "h3")
	if _, ok := r.Get("conn-A", "q1"); !ok {
		t.Fatal("Get(q1) before eviction returned !ok")
	}
	r.Set("conn-A", "q4", "h4")

	if _, ok := r.Get("conn-A", "q2"); ok {
		t.Error("expected q2 evicted (LRU), still present")
	}
	if _, ok := r.Get("conn-A", "q1"); !ok {
		t.Error("expected q1 retained (recently touched), evicted")
	}
	if _, ok := r.Get("conn-A", "q3"); !ok {
		t.Error("expected q3 retained, evicted")
	}
	if _, ok := r.Get("conn-A", "q4"); !ok {
		t.Error("expected q4 present, missing")
	}
}

func TestRelational_PrepStmt_LenReportsPerConn(t *testing.T) {
	t.Parallel()
	r := base.NewPrepStmtRegistry(16)
	if r.Len("missing") != 0 {
		t.Errorf("Len(missing) = %d, want 0", r.Len("missing"))
	}
	r.Set("c1", "q1", "h1")
	r.Set("c1", "q2", "h2")
	r.Set("c2", "q1", "h3")
	if got := r.Len("c1"); got != 2 {
		t.Errorf("Len(c1) = %d, want 2", got)
	}
	if got := r.Len("c2"); got != 1 {
		t.Errorf("Len(c2) = %d, want 1", got)
	}
}

func TestRelational_PrepStmt_ConcurrentSafe(t *testing.T) {
	t.Parallel()
	r := base.NewPrepStmtRegistry(64)

	var wg sync.WaitGroup
	const goroutines = 32
	const iter = 100

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conn := "conn-" + itoaForTest(id%4)
			for i := 0; i < iter; i++ {
				tmpl := "q" + itoaForTest(i%8)
				if i%17 == 0 {
					r.DropConn(conn)
					continue
				}
				if _, ok := r.Get(conn, tmpl); !ok {
					r.Set(conn, tmpl, "h"+itoaForTest(i))
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestRelational_PrepStmt_ZeroCapDefaults(t *testing.T) {
	t.Parallel()
	r := base.NewPrepStmtRegistry(0)
	r.Set("c", "q", "h")
	got, ok := r.Get("c", "q")
	if !ok {
		t.Fatal("registry with cap=0 silently dropped the entry")
	}
	if got != "h" {
		t.Errorf("got %v, want h", got)
	}
}

func itoaForTest(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
