package cleanse

import "sync"

// Pinner counts in-flight uses of a ruleset version so it is not garbage-collected while in use.
type Pinner struct {
	mu     sync.Mutex
	counts map[string]int
}

func NewPinner() *Pinner { return &Pinner{counts: map[string]int{}} }

func pinKey(tenant, name string, v Version) string {
	return tenant + "\x00" + name + "\x00" + v.String()
}

func (p *Pinner) Pin(tenant, name string, v Version) func() {
	key := pinKey(tenant, name, v)
	p.mu.Lock()
	p.counts[key]++
	p.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			p.counts[key]--
			if p.counts[key] <= 0 {
				delete(p.counts, key)
			}
			p.mu.Unlock()
		})
	}
}

func (p *Pinner) InFlight(tenant, name string, v Version) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.counts[pinKey(tenant, name, v)]
}
