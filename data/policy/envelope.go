package policy

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"

	"gopkg.in/yaml.v3"
)

// MaxBundleBytes is enforced before any YAML parsing.
const MaxBundleBytes = 512 * 1024

// MaxBundleNodes defends against alias expansion ("billion laughs").
const MaxBundleNodes = 10_000

const MaxBundleDepth = 32

var (
	ErrSignatureInvalid     = errors.New("policy: signature invalid")
	ErrUnknownSigner        = errors.New("policy: unknown signer key")
	ErrInactiveSigner       = errors.New("policy: signer key inactive")
	ErrBundleTooLarge       = errors.New("policy: bundle exceeds size limit")
	ErrBundleStructureLimit = errors.New("policy: bundle structure exceeds depth or node-count limit")
)

// Inactive keys still resolve so historical bundles verify; pass requireActive
// to demand a fresh signature.
type KeyRegistry interface {
	Lookup(keyID string) (pub ed25519.PublicKey, active bool, ok bool)
}

type InMemoryKeyRegistry struct {
	mu   sync.RWMutex
	keys map[string]keyEntry
}

type keyEntry struct {
	pub    ed25519.PublicKey
	active bool
}

func NewInMemoryKeyRegistry() *InMemoryKeyRegistry {
	return &InMemoryKeyRegistry{keys: make(map[string]keyEntry)}
}

// Register overwrites any existing entry for keyID.
func (r *InMemoryKeyRegistry) Register(keyID string, pub ed25519.PublicKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys[keyID] = keyEntry{pub: pub, active: true}
}

func (r *InMemoryKeyRegistry) Deactivate(keyID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := r.keys[keyID]; ok {
		e.active = false
		r.keys[keyID] = e
	}
}

func (r *InMemoryKeyRegistry) Lookup(keyID string) (ed25519.PublicKey, bool, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.keys[keyID]
	if !ok {
		return nil, false, false
	}
	return e.pub, e.active, true
}

// Canonicalise sorts every mapping by key so equivalent YAML yields identical bytes
// and a stable SHA-256.
func Canonicalise(raw []byte) ([]byte, error) {
	if len(raw) > MaxBundleBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrBundleTooLarge, len(raw))
	}
	var root yaml.Node
	if err := yaml.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("policy: canonicalise: %w", err)
	}
	if err := validateYAMLBounds(&root); err != nil {
		return nil, err
	}
	sortNode(&root)

	var buf yamlBuffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&root); err != nil {
		_ = enc.Close()
		return nil, fmt.Errorf("policy: canonicalise encode: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("policy: canonicalise close: %w", err)
	}
	return buf.Bytes(), nil
}

func validateYAMLBounds(n *yaml.Node) error {
	count := 0
	var walk func(node *yaml.Node, depth int) error
	walk = func(node *yaml.Node, depth int) error {
		if node == nil {
			return nil
		}
		if depth > MaxBundleDepth {
			return fmt.Errorf("%w: depth %d", ErrBundleStructureLimit, depth)
		}
		count++
		if count > MaxBundleNodes {
			return fmt.Errorf("%w: %d nodes", ErrBundleStructureLimit, count)
		}
		if node.Kind == yaml.AliasNode && node.Alias != nil {
			if err := walk(node.Alias, depth+1); err != nil {
				return err
			}
		}
		for _, c := range node.Content {
			if err := walk(c, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(n, 0)
}

type yamlBuffer struct{ b []byte }

func (y *yamlBuffer) Write(p []byte) (int, error) {
	y.b = append(y.b, p...)
	return len(p), nil
}

func (y *yamlBuffer) Bytes() []byte { return y.b }

func sortNode(n *yaml.Node) {
	if n == nil {
		return
	}
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, c := range n.Content {
			sortNode(c)
		}
	case yaml.MappingNode:
		type pair struct {
			k, v *yaml.Node
		}
		pairs := make([]pair, 0, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			pairs = append(pairs, pair{n.Content[i], n.Content[i+1]})
		}
		sort.SliceStable(pairs, func(i, j int) bool {
			return pairs[i].k.Value < pairs[j].k.Value
		})
		flat := make([]*yaml.Node, 0, len(n.Content))
		for _, p := range pairs {
			sortNode(p.v)
			flat = append(flat, p.k, p.v)
		}
		n.Content = flat
	}
}

func ComputeSHA(canonical []byte) [32]byte {
	return sha256Of(canonical)
}

func Sign(canonical []byte, priv ed25519.PrivateKey) []byte {
	return ed25519.Sign(priv, canonical)
}

// ParseAndVerify errors: ErrUnknownSigner, ErrInactiveSigner, ErrSignatureInvalid,
// ErrBundleTooLarge, ErrInvalidIdentifier, or a wrapped Parse error.
func ParseAndVerify(canonical []byte, signature []byte, keyID, tenant, role, version string, reg KeyRegistry, requireActive bool) (*Bundle, error) {
	if reg == nil {
		return nil, errors.New("policy: ParseAndVerify requires a key registry")
	}
	if len(canonical) > MaxBundleBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrBundleTooLarge, len(canonical))
	}
	if err := ValidateIdentifier(tenant); err != nil {
		return nil, fmt.Errorf("tenant: %w", err)
	}
	if err := ValidateIdentifier(role); err != nil {
		return nil, fmt.Errorf("role: %w", err)
	}
	pub, active, ok := reg.Lookup(keyID)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownSigner, keyID)
	}
	if requireActive && !active {
		return nil, fmt.Errorf("%w: %q", ErrInactiveSigner, keyID)
	}
	if !ed25519.Verify(pub, canonical, signature) {
		return nil, ErrSignatureInvalid
	}

	var root yaml.Node
	if err := yaml.Unmarshal(canonical, &root); err != nil {
		return nil, fmt.Errorf("policy: ParseAndVerify parse: %w", err)
	}
	if err := validateYAMLBounds(&root); err != nil {
		return nil, err
	}

	pol, err := Parse(canonical)
	if err != nil {
		return nil, fmt.Errorf("policy: ParseAndVerify parse: %w", err)
	}
	b := NewBundleFromPolicy(tenant, pol, canonical, version)
	b.Role = role
	return b, nil
}

func hexSHA(sha [32]byte) string { return hex.EncodeToString(sha[:]) }
