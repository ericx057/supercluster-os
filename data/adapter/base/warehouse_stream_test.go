package base_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type chunkSeq struct {
	chunks []base.Chunk
	err    error
	calls  int
}

func (f *chunkSeq) Fetch(_ context.Context, _ base.JobHandle, _ string) (base.Chunk, error) {
	if f.calls >= len(f.chunks) {
		return base.Chunk{}, f.err
	}
	c := f.chunks[f.calls]
	f.calls++
	return c, nil
}

func newStream(f base.ChunkFetcher) *base.ChunkStream {
	return base.NewChunkStream(base.NewChunkResult(fakeJobHandle{id: "j", src: "s"}, f, 0), nil)
}

func TestChunkStreamRowReader(t *testing.T) {
	var _ core.RowReader = (*base.ChunkStream)(nil)
	f := &chunkSeq{chunks: []base.Chunk{
		{Columns: []string{"id", "name"}, Rows: []core.Row{row(int64(1), "a"), row(int64(2), nil)}},
		{Columns: []string{"other", "names"}, Rows: []core.Row{row(int64(3), "c")}, Done: true},
	}}
	s := newStream(f)
	defer func() { _ = s.Close() }()
	if s.Columns() != nil {
		t.Fatalf("Columns before Next = %v, want nil", s.Columns())
	}
	var got [][]any
	for s.Next(context.Background()) {
		if want := []string{"id", "name"}; !reflect.DeepEqual(s.Columns(), want) {
			t.Fatalf("Columns = %v, want stable %v", s.Columns(), want)
		}
		got = append(got, append([]any(nil), s.Row()...))
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err = %v", err)
	}
	want := [][]any{{int64(1), "a"}, {int64(2), nil}, {int64(3), "c"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows = %#v, want %#v", got, want)
	}
	if s.Next(context.Background()) {
		t.Error("Next after EOF = true")
	}
}

func TestChunkStreamFailsOnMisalignedRow(t *testing.T) {
	s := newStream(&chunkSeq{chunks: []base.Chunk{
		{Columns: []string{"id"}, Rows: []core.Row{row(int64(1), "extra")}, Done: true},
	}})
	if s.Next(context.Background()) {
		t.Fatal("Next = true for a row wider than its columns")
	}
	var ce *core.Error
	if !errors.As(s.Err(), &ce) || ce.Code != core.INTERNAL_ERROR {
		t.Fatalf("Err = %v, want INTERNAL_ERROR", s.Err())
	}
}

func TestChunkStreamTranslatesFetchError(t *testing.T) {
	boom := errors.New("boom")
	translated := core.New(core.SOURCE_UNAVAILABLE, "x")
	s := base.NewChunkStream(base.NewChunkResult(fakeJobHandle{id: "j", src: "s"}, &chunkSeq{err: boom}, 0), func(err error) error {
		if !errors.Is(err, boom) {
			t.Errorf("translate got %v", err)
		}
		return translated
	})
	if s.Next(context.Background()) {
		t.Fatal("Next = true on fetch error")
	}
	if s.Err() != translated {
		t.Fatalf("Err = %v, want translated", s.Err())
	}
}
