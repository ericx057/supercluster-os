package deployenv_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const EnvName = "SUPERCLUSTER_ENV"

var getenvRe = regexp.MustCompile(`\bGetenv\("([A-Z0-9_]+)"\)|\bgetenv\("([A-Z0-9_]+)"\)`)

var envNameRe = regexp.MustCompile(`^(DEPLOY|DEPLOYMENT|APP|GO|NODE|RUN|RUNTIME|SUPERCLUSTER)_ENV$|^ENV$|^ENVIRONMENT$`)

// A binary reading the wrong name gets IsProduction("") == false and silently
// disables every production refusal it guards.
func TestOnlySuperclusterEnvSelectsProduction(t *testing.T) {
	root := repoRoot(t)
	var offenders []string

	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if info.IsDir() {
			switch info.Name() {
			case ".git", "node_modules", "vendor", "web", "docs", "deploy":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, rerr := os.ReadFile(path)
		if rerr != nil {
			return nil
		}
		for _, m := range getenvRe.FindAllStringSubmatch(string(src), -1) {
			name := m[1]
			if name == "" {
				name = m[2]
			}
			if envNameRe.MatchString(name) && name != EnvName {
				rel, _ := filepath.Rel(root, path)
				offenders = append(offenders, rel+": "+name)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}

	if len(offenders) > 0 {
		t.Errorf("these read a deployment-environment variable other than %s, so their production "+
			"refusals are off in every real deployment:\n  %s", EnvName, strings.Join(offenders, "\n  "))
	}
}

// Fails if the regexp drifts away from how the tree spells an env read.
func TestEnvNameGuardStillSeesTheRealReads(t *testing.T) {
	root := repoRoot(t)
	found := 0
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, rerr := os.ReadFile(path)
		if rerr != nil {
			return nil
		}
		for _, m := range getenvRe.FindAllStringSubmatch(withoutLineComments(string(src)), -1) {
			if m[1] == EnvName || m[2] == EnvName {
				found++
			}
		}
		return nil
	})
	if found < 3 {
		t.Fatalf("found only %d reads of %s; the regexp no longer matches the tree's environment "+
			"reads, so TestOnlySuperclusterEnvSelectsProduction is not guarding anything", found, EnvName)
	}
}

func withoutLineComments(src string) string {
	lines := strings.Split(src, "\n")
	code := make([]string, 0, len(lines))
	for _, l := range lines {
		if !strings.HasPrefix(strings.TrimSpace(l), "//") {
			code = append(code, l)
		}
	}
	return strings.Join(code, "\n")
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	for i := 0; i < 10; i++ {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("could not locate the module root (no go.mod above the test directory)")
	return ""
}
