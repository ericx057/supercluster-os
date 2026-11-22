package oauthbroker

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestMemoryStore_PutGetDelete(t *testing.T) {
	s := NewMemoryStore()
	k := Key{Tenant: "t1", Provider: "salesforce", Principal: "acct1"}
	want := Token{Access: "a", Refresh: "r", Expiry: time.Unix(100, 0).UTC(), Scopes: []string{"read"}}
	if err := s.Put(context.Background(), k, want); err != nil {
		t.Fatal(err)
	}
	got, ok, err := s.Get(context.Background(), k)
	if err != nil || !ok {
		t.Fatalf("Get ok=%v err=%v", ok, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}
	if err := s.Delete(context.Background(), k); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.Get(context.Background(), k); ok {
		t.Fatal("want miss after delete")
	}
}

func TestMemoryStore_DefensiveCopy(t *testing.T) {
	s := NewMemoryStore()
	k := Key{Tenant: "t1", Provider: "google", Principal: "u1"}
	in := Token{Access: "a", Scopes: []string{"read"}}
	if err := s.Put(context.Background(), k, in); err != nil {
		t.Fatal(err)
	}
	in.Scopes[0] = "mutated"

	got, _, _ := s.Get(context.Background(), k)
	if got.Scopes[0] != "read" {
		t.Fatalf("Put did not copy scopes: got %q", got.Scopes[0])
	}
	got.Scopes[0] = "mutated"

	again, _, _ := s.Get(context.Background(), k)
	if again.Scopes[0] != "read" {
		t.Fatalf("Get did not copy scopes: got %q", again.Scopes[0])
	}
}
