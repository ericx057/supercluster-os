package policy

import (
	"embed"
	"fmt"
	"path"
	"sort"
	"strings"
)

//go:embed examples/*.yaml
var libraryFS embed.FS

// Description comes from the YAML's leading comment block.
type ReferencePolicy struct {
	Name        string
	Description string
	Raw         []byte
	Policy      Policy
}

const defaultDescription = "Reference policy from the supercluster starter library."

// Library returns example policies sorted by Name, as independent copies. They are
// starting points to fork, not a baseline; production loading is refused.
func Library() ([]ReferencePolicy, error) {
	entries, err := libraryFS.ReadDir("examples")
	if err != nil {
		return nil, fmt.Errorf("policy library: read embedded dir: %w", err)
	}
	out := make([]ReferencePolicy, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(name, ".yaml") {
			continue
		}
		full := path.Join("examples", name)
		raw, err := libraryFS.ReadFile(full)
		if err != nil {
			return nil, fmt.Errorf("policy library: read %s: %w", full, err)
		}
		parsed, err := Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("policy library: parse %s: %w", full, err)
		}
		parsed = parsed.AssignRuleIDs()
		out = append(out, ReferencePolicy{
			Name:        strings.TrimSuffix(name, ".yaml"),
			Description: firstComment(raw),
			Raw:         raw,
			Policy:      parsed,
		})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func firstComment(raw []byte) string {
	lines := strings.Split(string(raw), "\n")
	var parts []string
	for _, ln := range lines {
		trimmed := strings.TrimSpace(ln)
		if trimmed == "" && len(parts) == 0 {
			continue
		}
		if !strings.HasPrefix(trimmed, "#") {
			break
		}
		body := strings.TrimSpace(strings.TrimPrefix(trimmed, "#"))
		parts = append(parts, body)
	}
	if len(parts) == 0 {
		return defaultDescription
	}
	return strings.Join(parts, " ")
}
