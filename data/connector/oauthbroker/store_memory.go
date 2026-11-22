package oauthbroker

import (
	"context"
	"sync"
)

type memoryStore struct {
	mu sync.RWMutex
	m  map[Key]Token
}

func NewMemoryStore() TokenStore {
	return &memoryStore{m: make(map[Key]Token)}
}

func (s *memoryStore) Get(_ context.Context, k Key) (Token, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.m[k]
	return cloneToken(t), ok, nil
}

func (s *memoryStore) Put(_ context.Context, k Key, t Token) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = cloneToken(t)
	return nil
}

func (s *memoryStore) Delete(_ context.Context, k Key) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, k)
	return nil
}
