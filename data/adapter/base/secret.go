package base

import "sync"

// Secret's String, MarshalText and MarshalJSON emit "<redacted>". Read plaintext via Bytes;
// callers must Zeroize at shutdown.
type Secret struct {
	mu  sync.Mutex
	buf []byte
}

func NewSecret(s string) *Secret {
	if s == "" {
		return &Secret{}
	}
	return &Secret{buf: []byte(s)}
}

// Bytes returns a copy the caller should wipe after use.
func (s *Secret) Bytes() []byte {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]byte, len(s.buf))
	copy(out, s.buf)
	return out
}

func (s *Secret) Empty() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.buf) == 0
}

// Zeroize overwrites the buffer with zeros. Idempotent.
func (s *Secret) Zeroize() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.buf {
		s.buf[i] = 0
	}
	s.buf = nil
}

func (s *Secret) String() string { return "<redacted>" }

func (s *Secret) MarshalText() ([]byte, error) { return []byte("<redacted>"), nil }

func (s *Secret) MarshalJSON() ([]byte, error) { return []byte(`"<redacted>"`), nil }
