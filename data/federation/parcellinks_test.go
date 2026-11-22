package federation

import (
	"reflect"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

func TestParcelLinks_RoundTrip(t *testing.T) {
	resolved := []catalog.EntityLink{
		{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"},
	}
	links := parcelLinksFrom(resolved)
	if len(links) != 1 {
		t.Fatalf("want 1 link, got %d", len(links))
	}
	want := parcel.Link{Name: "crm-hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "id"}
	if links[0] != want {
		t.Fatalf("parcelLinksFrom = %+v, want %+v", links[0], want)
	}

	back := entityLinksFrom(links)
	if !reflect.DeepEqual(back, resolved) {
		t.Fatalf("entityLinksFrom(parcelLinksFrom(x)) = %+v, want %+v", back, resolved)
	}
}

func TestParcelLinks_EmptyMapsToNil(t *testing.T) {
	if got := parcelLinksFrom(nil); got != nil {
		t.Fatalf("parcelLinksFrom(nil) = %#v, want nil", got)
	}
	if got := parcelLinksFrom([]catalog.EntityLink{}); got != nil {
		t.Fatalf("parcelLinksFrom(empty) = %#v, want nil", got)
	}
	if got := entityLinksFrom(nil); got != nil {
		t.Fatalf("entityLinksFrom(nil) = %#v, want nil", got)
	}
	if got := entityLinksFrom([]parcel.Link{}); got != nil {
		t.Fatalf("entityLinksFrom(empty) = %#v, want nil", got)
	}
}
