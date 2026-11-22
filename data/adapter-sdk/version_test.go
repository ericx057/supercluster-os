package sdk_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"runtime"
	"testing"

	sdk "github.com/ericx057/supercluster-dataplane/data/adapter-sdk"
)

func TestVersionSemver(t *testing.T) {
	pattern := regexp.MustCompile(`^v1\.\d+\.\d+$`)
	if !pattern.MatchString(sdk.Version) {
		t.Errorf("sdk.Version %q does not match ^v1\\.\\d+\\.\\d+$", sdk.Version)
	}
	if sdk.Version != "v1.0.0" {
		t.Errorf("sdk.Version = %q; want \"v1.0.0\"", sdk.Version)
	}
}

func TestSDKVersionFunc(t *testing.T) {
	if got := sdk.SDKVersion(); got != sdk.Version {
		t.Errorf("sdk.SDKVersion() = %q; want %q", got, sdk.Version)
	}
}

func TestSDKExportsOnlyAllowlistedIdentifiers(t *testing.T) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	sdkDir := filepath.Dir(thisFile)

	allowedSdkGo := map[string]bool{
		"Adapter":                   true,
		"Query":                     true,
		"Mutation":                  true,
		"Result":                    true,
		"Schema":                    true,
		"Capabilities":              true,
		"Health":                    true,
		"ConnectionConfig":          true,
		"FilterDoc":                 true,
		"FilterValue":               true,
		"SortClause":                true,
		"Connection":                true,
		"ErrorCode":                 true,
		"Error":                     true,
		"ConsistencyModel":          true,
		"AdapterID":                 true,
		"Field":                     true,
		"OK":                        true,
		"PERMISSION_DENIED":         true,
		"RATE_LIMITED":              true,
		"INVALID_QUERY":             true,
		"SOURCE_UNAVAILABLE":        true,
		"QUERY_TIMEOUT":             true,
		"RESULT_TOO_LARGE":          true,
		"QUERY_TOO_EXPENSIVE":       true,
		"SCHEMA_NOT_FOUND":          true,
		"POLICY_TIMEOUT":            true,
		"APPROVAL_REQUIRED":         true,
		"APPROVAL_REJECTED":         true,
		"APPROVAL_TIMEOUT":          true,
		"LLM_QUERY_DENIED":          true,
		"SCHEMA_OBJECT_GONE":        true,
		"STREAM_ABANDONED":          true,
		"STREAM_BACKPRESSURE":       true,
		"ADAPTER_BUDGET_EXCEEDED":   true,
		"SAGA_COMPENSATED":          true,
		"QUARANTINED":               true,
		"FEATURE_DISABLED":          true,
		"SOURCE_NOT_FOUND":          true,
		"CONTEXT_CANCELED":          true,
		"INIT_ERROR":                true,
		"SIGNATURE_REJECTED":        true,
		"PARTIAL_RESULT":            true,
		"INTERNAL_ERROR":            true,
		"TEMPLATE_NOT_FOUND":        true,
		"TEMPLATE_PARAM_INVALID":    true,
		"TEMPLATE_APPROVAL_INVALID": true,
		"SAGA_LIMIT_EXCEEDED":       true,
		"SAGA_COMPENSATION_FAILED":  true,
		"SAGA_STUCK":                true,
		"SAGA_STEP_FAILED":          true,
		"SCHEMA_DRIFT_BLOCKED":      true,
		"SCHEMA_QUARANTINED":        true,
		"CLASSIFIER_DISABLED":       true,
		"CLASSIFIER_TIMEOUT":        true,
		"RESIDENCY_VIOLATION":       true,
		"QUALITY_THRESHOLD_FAILED":  true,
		"CLEANSE_RULE_INVALID":      true,
		"CLEAN_JOB_HALTED":          true,
		"CLEAN_JOB_STUCK":           true,
		"CLEAN_CANARY_FAILED":       true,
		"CLEAN_RECONCILE_FAILED":    true,
		"CLEAN_ROLLBACK_FAILED":     true,
		"Wrap":                      true,
		"New":                       true,
	}
	allowedVersionGo := map[string]bool{
		"Version":    true,
		"SDKVersion": true,
	}

	files := map[string]map[string]bool{
		filepath.Join(sdkDir, "sdk.go"):     allowedSdkGo,
		filepath.Join(sdkDir, "version.go"): allowedVersionGo,
	}

	fset := token.NewFileSet()
	for path, allowed := range files {
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() && !allowed[s.Name.Name] {
							t.Errorf("%s: unexpected exported type %q", path, s.Name.Name)
						}
					case *ast.ValueSpec:
						for _, name := range s.Names {
							if name.IsExported() && !allowed[name.Name] {
								t.Errorf("%s: unexpected exported value %q", path, name.Name)
							}
						}
					}
				}
			case *ast.FuncDecl:
				if d.Name.IsExported() && !allowed[d.Name.Name] {
					t.Errorf("%s: unexpected exported function %q", path, d.Name.Name)
				}
			}
		}
	}
}
