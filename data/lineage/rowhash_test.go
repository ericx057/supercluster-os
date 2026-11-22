package lineage

import (
	"bytes"
	"errors"
	"regexp"
	"strings"
	"testing"
)

func TestHashRow_KnownVectors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		input []byte
		want  string
	}{
		{
			name:  "empty_string",
			input: []byte(""),
			want:  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
		{
			name:  "abc",
			input: []byte("abc"),
			want:  "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
		},
		{
			name:  "hello_world",
			input: []byte("hello world"),
			want:  "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := HashRow(tc.input)
			if got != tc.want {
				t.Fatalf("HashRow(%q) = %q; want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestHashRow_NilEqualsEmpty(t *testing.T) {
	t.Parallel()
	const emptyDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	if got := HashRow(nil); got != emptyDigest {
		t.Fatalf("HashRow(nil) = %q; want %q", got, emptyDigest)
	}
	if got := HashRow([]byte{}); got != emptyDigest {
		t.Fatalf("HashRow([]byte{}) = %q; want %q", got, emptyDigest)
	}
}

func TestHashRow_Deterministic(t *testing.T) {
	t.Parallel()
	payload := []byte(`{"id":42,"name":"alice"}`)
	first := HashRow(payload)
	for i := 0; i < 1000; i++ {
		if got := HashRow(payload); got != first {
			t.Fatalf("call %d: HashRow drifted: got %q, want %q", i, got, first)
		}
	}
}

func TestHashRow_LowercaseOnly(t *testing.T) {
	t.Parallel()
	re := regexp.MustCompile(`^[0-9a-f]{64}$`)
	inputs := [][]byte{
		nil,
		[]byte(""),
		[]byte("abc"),
		[]byte("hello world"),
		[]byte("\x00\x01\x02\xff"),
		bytes.Repeat([]byte("A"), 1024),
	}
	for _, in := range inputs {
		got := HashRow(in)
		if !re.MatchString(got) {
			t.Errorf("HashRow(%q) = %q; want match %s", in, got, re)
		}
	}
}

func TestHashRow_PassesLineageValidation(t *testing.T) {
	withFixedNow(t, fixedNow())
	in := validInput(t)
	in.RowHashes = []string{
		HashRow([]byte("row-1")),
		HashRow([]byte("row-2")),
		HashRow(nil),
	}
	rec, err := BuildLinkRecord(in)
	if err != nil {
		t.Fatalf("BuildLinkRecord with HashRow output: unexpected err = %v", err)
	}
	if len(rec.RowHashes) != 3 {
		t.Fatalf("len(RowHashes) = %d; want 3", len(rec.RowHashes))
	}
	for i, h := range rec.RowHashes {
		if len(h) != 64 {
			t.Errorf("RowHashes[%d] length = %d; want 64", i, len(h))
		}
	}
}

func TestHashRowReader_MatchesHashRow(t *testing.T) {
	t.Parallel()
	cases := [][]byte{
		nil,
		[]byte("abc"),
		[]byte("hello world"),
		bytes.Repeat([]byte("z"), 4096),
	}
	for _, payload := range cases {
		want := HashRow(payload)
		got, err := HashRowReader(bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("HashRowReader(%q): unexpected err = %v", payload, err)
		}
		if got != want {
			t.Errorf("HashRowReader(%q) = %q; HashRow(...) = %q", payload, got, want)
		}
	}
}

type errReader struct {
	data []byte
	pos  int
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, r.err
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	if r.pos >= len(r.data) {
		return n, r.err
	}
	return n, nil
}

var sentinelReadErr = errors.New("simulated mid-stream read failure")

func TestHashRowReader_PropagatesReadError(t *testing.T) {
	t.Parallel()
	r := &errReader{data: []byte("partial-payload"), err: sentinelReadErr}
	got, err := HashRowReader(r)
	if err == nil {
		t.Fatalf("HashRowReader on failing reader: err = nil; want non-nil")
	}
	if !errors.Is(err, sentinelReadErr) {
		t.Errorf("err does not wrap sentinel: %v", err)
	}
	if !strings.Contains(err.Error(), "hash_row") {
		t.Errorf("err message %q missing hash_row prefix", err.Error())
	}
	if got != "" {
		t.Errorf("digest on error = %q; want empty string", got)
	}
}

func TestHashRow_LargeInput(t *testing.T) {
	t.Parallel()
	const size = 4 * 1024 * 1024
	payload := bytes.Repeat([]byte{0xAB}, size)
	got := HashRow(payload)
	if len(got) != 64 {
		t.Fatalf("len(HashRow) on 4MB payload = %d; want 64", len(got))
	}
}

func TestHashRow_StreamsCorrectlyOverChunks(t *testing.T) {
	t.Parallel()
	payload := bytes.Repeat([]byte("chunk-bytes-"), 8500)
	direct := HashRow(payload)
	streamed, err := HashRowReader(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("HashRowReader: unexpected err = %v", err)
	}
	if direct != streamed {
		t.Fatalf("direct = %q; streamed = %q (mismatch)", direct, streamed)
	}
}
