package federation

import (
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/parcel"
)

// parcelLinksFrom stores the resolved sides; Name is for error messages only and
// must never be resolved again.
func parcelLinksFrom(resolved []catalog.EntityLink) []parcel.Link {
	if len(resolved) == 0 {
		return nil
	}
	out := make([]parcel.Link, len(resolved))
	for i, r := range resolved {
		out[i] = parcel.Link{
			Name:        r.Name,
			LeftSource:  r.LeftSource,
			LeftField:   r.LeftField,
			RightSource: r.RightSource,
			RightField:  r.RightField,
		}
	}
	return out
}

func entityLinksFrom(links []parcel.Link) []catalog.EntityLink {
	if len(links) == 0 {
		return nil
	}
	out := make([]catalog.EntityLink, len(links))
	for i, l := range links {
		out[i] = catalog.EntityLink{
			Name:        l.Name,
			LeftSource:  l.LeftSource,
			LeftField:   l.LeftField,
			RightSource: l.RightSource,
			RightField:  l.RightField,
		}
	}
	return out
}
