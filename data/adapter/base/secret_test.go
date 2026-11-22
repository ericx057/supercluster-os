package base

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestSecret_String_Redacted(t *testing.T) {
	s := NewSecret("super-secret-token")
	if got := fmt.Sprintf("%v", s); got != "<redacted>" {
		t.Fatalf("got %q", got)
	}
	if got := s.String(); got != "<redacted>" {
		t.Fatalf("got %q", got)
	}
}

func TestSecret_MarshalJSON_Redacted(t *testing.T) {
	s := NewSecret("ASDF")
	type wrap struct {
		API *Secret `json:"api"`
	}
	b, err := json.Marshal(wrap{API: s})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "ASDF") {
		t.Fatalf("plaintext leaked: %s", b)
	}
}

func TestSecret_Bytes_ReturnsCopy(t *testing.T) {
	s := NewSecret("abc")
	a := s.Bytes()
	a[0] = 'X'
	b := s.Bytes()
	if b[0] != 'a' {
		t.Fatal("Bytes did not return a copy")
	}
}

func TestSecret_Zeroize_WipesBuffer(t *testing.T) {
	s := NewSecret("abc")
	s.Zeroize()
	if !s.Empty() {
		t.Fatal("Empty should be true after Zeroize")
	}
	if got := s.Bytes(); len(got) != 0 {
		t.Fatalf("Bytes after Zeroize=%v", got)
	}
}

func TestSecret_NilSafe(t *testing.T) {
	var s *Secret
	if !s.Empty() {
		t.Fatal("nil Empty=false")
	}
	if s.Bytes() != nil {
		t.Fatal("nil Bytes != nil")
	}
	s.Zeroize()
}

func TestSecret_NewFromEmptyString(t *testing.T) {
	s := NewSecret("")
	if !s.Empty() {
		t.Fatal("empty input must yield Empty()")
	}
}
