package catalog

import (
	"testing"
)

func TestEntityLinks_UnknownFailsClosed(t *testing.T) {
	l := NewInMemoryEntityLinks()
	if err := l.Put("acme", EntityLink{Name: "customer", LeftSource: "zendesk", LeftField: "cust_id", RightSource: "gcalendar", RightField: "cust_id"}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Get("acme", "customer"); err != nil {
		t.Fatalf("declared link must resolve: %v", err)
	}
	if _, err := l.Get("acme", "nope"); err == nil {
		t.Fatal("unknown link MUST fail closed")
	}
	if _, err := l.Get("other-tenant", "customer"); err == nil {
		t.Fatal("cross-tenant link leak MUST fail closed")
	}
}

func TestEntityLinks_PutValidatesFailClosed(t *testing.T) {
	l := NewInMemoryEntityLinks()
	valid := EntityLink{Name: "customer", LeftSource: "zendesk", LeftField: "cust_id", RightSource: "gcalendar", RightField: "cust_id"}
	if err := l.Put("", valid); err == nil {
		t.Fatal("empty tenant MUST be rejected")
	}
	for _, link := range []EntityLink{
		{LeftSource: "a", LeftField: "b", RightSource: "c", RightField: "d"},
		{Name: "n", LeftField: "b", RightSource: "c", RightField: "d"},
		{Name: "n", LeftSource: "a", RightSource: "c", RightField: "d"},
		{Name: "n", LeftSource: "a", LeftField: "b", RightField: "d"},
		{Name: "n", LeftSource: "a", LeftField: "b", RightSource: "c"},
	} {
		if err := l.Put("acme", link); err == nil {
			t.Fatalf("empty-field link MUST be rejected: %+v", link)
		}
	}
}
