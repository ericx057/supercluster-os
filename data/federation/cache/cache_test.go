package cache

import (
	"testing"
	"time"
)

func TestCache_PutGetTTL(t *testing.T) {
	now := time.Now()
	c, err := New(10, 30*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	c.Put("k", "v")
	if v, ok := c.Get("k"); !ok || v.(string) != "v" {
		t.Fatalf("want hit v, got %v %v", v, ok)
	}
	now = now.Add(31 * time.Second)
	if _, ok := c.Get("k"); ok {
		t.Fatal("expired entry must miss")
	}
	if c.Len() != 0 {
		t.Fatalf("expired entry must be evicted on Get, len=%d", c.Len())
	}
}

func TestCache_LRUEviction(t *testing.T) {
	now := time.Now()
	c, _ := New(2, time.Minute, func() time.Time { return now })
	c.Put("a", 1)
	c.Put("b", 2)
	c.Get("a")
	c.Put("c", 3)
	if _, ok := c.Get("b"); ok {
		t.Fatal("b should have been evicted")
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("a should survive")
	}
}

func TestCache_PutRefreshesTTLAndValue(t *testing.T) {
	now := time.Now()
	c, _ := New(2, 30*time.Second, func() time.Time { return now })
	c.Put("k", 1)
	now = now.Add(20 * time.Second)
	c.Put("k", 2)
	now = now.Add(20 * time.Second)
	if v, ok := c.Get("k"); !ok || v.(int) != 2 {
		t.Fatalf("refreshed entry must live: %v %v", v, ok)
	}
}

func TestCache_ByteBudget(t *testing.T) {
	now := time.Now()
	newCache := func() *Cache {
		c, _ := New(100, time.Minute, func() time.Time { return now })
		c.maxBytes, c.maxEntry = 100, 60
		return c
	}

	t.Run("total budget evicts least recently used", func(t *testing.T) {
		c := newCache()
		c.PutSized("a", 1, 40)
		c.PutSized("b", 2, 40)
		c.Get("a")
		c.PutSized("c", 3, 40)
		if _, ok := c.Get("b"); ok {
			t.Fatal("b should have been evicted for bytes")
		}
		if _, ok := c.Get("a"); !ok {
			t.Fatal("a should survive")
		}
		if c.used != 80 {
			t.Fatalf("used = %d, want 80", c.used)
		}
	})

	t.Run("an oversized value is not cached and drops the stale one", func(t *testing.T) {
		c := newCache()
		c.PutSized("k", "small", 10)
		c.PutSized("k", "huge", 61)
		if _, ok := c.Get("k"); ok {
			t.Fatal("an over-budget value must not be retained, nor the value it replaced")
		}
		if c.used != 0 || c.Len() != 0 {
			t.Fatalf("used=%d len=%d, want 0 0", c.used, c.Len())
		}
	})

	t.Run("replace, expiry and flush keep the accounting", func(t *testing.T) {
		c := newCache()
		c.PutSized("k", 1, 50)
		c.PutSized("k", 2, 20)
		if c.used != 20 {
			t.Fatalf("after replace used = %d, want 20", c.used)
		}
		now = now.Add(2 * time.Minute)
		c.Get("k")
		if c.used != 0 {
			t.Fatalf("after expiry used = %d, want 0", c.used)
		}
		c.PutSized("j", 1, 50)
		c.Flush()
		if c.used != 0 {
			t.Fatalf("after flush used = %d, want 0", c.used)
		}
	})

	t.Run("production budgets are set by New", func(t *testing.T) {
		c, _ := New(1, time.Minute, func() time.Time { return now })
		if c.maxBytes != MaxBytes || c.maxEntry != MaxEntryBytes {
			t.Fatalf("budgets = %d/%d, want %d/%d", c.maxBytes, c.maxEntry, MaxBytes, MaxEntryBytes)
		}
	})
}

func TestCache_FlushAndConstruction(t *testing.T) {
	now := time.Now()
	c, _ := New(2, time.Minute, func() time.Time { return now })
	c.Put("k", 1)
	c.Flush()
	if c.Len() != 0 {
		t.Fatal("flush must empty the cache")
	}
	for _, bad := range []func() (*Cache, error){
		func() (*Cache, error) { return New(0, time.Minute, func() time.Time { return now }) },
		func() (*Cache, error) { return New(1, 0, func() time.Time { return now }) },
		func() (*Cache, error) { return New(1, time.Minute, nil) },
	} {
		if _, err := bad(); err == nil {
			t.Fatal("invalid construction must fail")
		}
	}
}
