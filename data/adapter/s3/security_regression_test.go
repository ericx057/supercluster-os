package s3

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestSplitTarget_RejectsEncodedTraversal(t *testing.T) {
	cases := []string{
		"my-bucket/tenant-a/%2e%2e/tenant-b/secret",
		"my-bucket/tenant-a/%252e%252e/secret",
		"my-bucket/tenant-a/foo\x00bar",
	}
	for _, tc := range cases {
		if _, _, err := SplitTarget(tc); err == nil {
			t.Fatalf("expected SplitTarget(%q) to reject traversal/null", tc)
		}
	}
}

func TestErrMap_PreservesTypedCoreError(t *testing.T) {
	em := NewErrMap()
	orig := core.New(core.RESULT_TOO_LARGE, "s3_stream_chunk_oversize")
	got := em.Wrap(orig)
	if !errors.Is(got, orig) || got.Code != core.RESULT_TOO_LARGE {
		t.Fatalf("Wrap(RESULT_TOO_LARGE) = %v, want RESULT_TOO_LARGE", got)
	}
}
