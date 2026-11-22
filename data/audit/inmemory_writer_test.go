package audit

import (
	"context"
	"testing"
)

func TestNewInMemoryWriter_ReturnsUsableWriter(t *testing.T) {
	w := NewInMemoryWriter()
	if w == nil {
		t.Fatal("NewInMemoryWriter: returned nil Writer")
	}

	if _, ok := w.(SourceWriter); !ok {
		t.Fatal("NewInMemoryWriter: result does not satisfy SourceWriter")
	}
	if _, ok := w.(CleanApplyWriter); !ok {
		t.Fatal("NewInMemoryWriter: result does not satisfy CleanApplyWriter")
	}
}

func TestNewInMemoryWriter_BasicWriteSucceeds(t *testing.T) {
	w := NewInMemoryWriter()
	if err := w.WriteIntent(context.Background(), sampleIntent()); err != nil {
		t.Fatalf("WriteIntent through in-memory writer: %v", err)
	}
}
