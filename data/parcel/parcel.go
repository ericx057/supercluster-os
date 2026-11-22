package parcel

import (
	"errors"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const Version = 2

const maxLinks = 1

type Access struct {
	Source   string
	Schema   string
	Table    string
	Columns  []string
	Filter   core.FilterDoc
	Residual []core.FilterNode
	Limit    int
}

type AccessSet []Access

type Link struct {
	Name        string
	LeftSource  string
	LeftField   string
	RightSource string
	RightField  string
}

type Parcel struct {
	V        int
	Tenant   string
	Bearer   string
	Redeemer string
	Workflow string
	Accesses AccessSet
	Links    []Link
	Hop      int
	Exp      time.Time
}

var (
	ErrWrongVersion      = errors.New("parcel: wrong version")
	ErrEmptyTenant       = errors.New("parcel: empty tenant")
	ErrEmptyBearer       = errors.New("parcel: empty bearer")
	ErrNegativeHop       = errors.New("parcel: negative hop")
	ErrZeroExpiry        = errors.New("parcel: zero expiry")
	ErrEmptyAccesses     = errors.New("parcel: empty accesses")
	ErrEmptyAccessSource = errors.New("parcel: access with empty source")

	ErrTooManyLinks        = errors.New("parcel: more than one link")
	ErrEmptyLinkField      = errors.New("parcel: link with an empty side")
	ErrSelfJoinLink        = errors.New("parcel: link joins a source to itself")
	ErrLinkSourceUngranted = errors.New("parcel: link names a source outside accesses")
	ErrJoinedParcelWidened = errors.New("parcel: a joined parcel grants a source the link does not join")
)

func (p Parcel) Validate() error {
	if p.V != Version {
		return ErrWrongVersion
	}
	if p.Tenant == "" {
		return ErrEmptyTenant
	}
	if p.Bearer == "" {
		return ErrEmptyBearer
	}
	if p.Hop < 0 {
		return ErrNegativeHop
	}
	if p.Exp.IsZero() {
		return ErrZeroExpiry
	}
	if len(p.Accesses) == 0 {
		return ErrEmptyAccesses
	}
	for _, a := range p.Accesses {
		if a.Source == "" {
			return ErrEmptyAccessSource
		}
	}
	if len(p.Links) > maxLinks {
		return ErrTooManyLinks
	}
	for _, l := range p.Links {
		if l.LeftSource == "" || l.LeftField == "" || l.RightSource == "" || l.RightField == "" {
			return ErrEmptyLinkField
		}
		if l.LeftSource == l.RightSource {
			return ErrSelfJoinLink
		}
		if !grantsSource(p.Accesses, l.LeftSource) || !grantsSource(p.Accesses, l.RightSource) {
			return ErrLinkSourceUngranted
		}
		for _, a := range p.Accesses {
			if a.Source != l.LeftSource && a.Source != l.RightSource {
				return ErrJoinedParcelWidened
			}
		}
	}
	return nil
}

func grantsSource(accesses AccessSet, source string) bool {
	for _, a := range accesses {
		if a.Source == source {
			return true
		}
	}
	return false
}

func (p Parcel) Expired(now time.Time) bool {
	return !now.Before(p.Exp)
}
