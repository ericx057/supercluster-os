package parcel

import (
	"errors"
	"testing"
	"time"
)

func validParcel() Parcel {
	return Parcel{
		V:        Version,
		Tenant:   "tenant-a",
		Bearer:   "bearer-a",
		Workflow: "workflow-a",
		Accesses: AccessSet{{Source: "postgres-main"}},
		Hop:      0,
		Exp:      time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(Parcel) Parcel
		wantErr error
	}{
		{"valid", func(p Parcel) Parcel { return p }, nil},
		{"wrong_version", func(p Parcel) Parcel { p.V = Version + 1; return p }, ErrWrongVersion},
		{"empty_tenant", func(p Parcel) Parcel { p.Tenant = ""; return p }, ErrEmptyTenant},
		{"empty_bearer", func(p Parcel) Parcel { p.Bearer = ""; return p }, ErrEmptyBearer},
		{"empty_redeemer_is_valid", func(p Parcel) Parcel { p.Redeemer = ""; return p }, nil},
		{"redeemer_set_is_valid", func(p Parcel) Parcel { p.Redeemer = "agent-1"; return p }, nil},
		{"negative_hop", func(p Parcel) Parcel { p.Hop = -1; return p }, ErrNegativeHop},
		{"zero_expiry", func(p Parcel) Parcel { p.Exp = time.Time{}; return p }, ErrZeroExpiry},
		{"empty_accesses", func(p Parcel) Parcel { p.Accesses = nil; return p }, ErrEmptyAccesses},
		{"access_empty_source", func(p Parcel) Parcel {
			p.Accesses = AccessSet{{Source: ""}}
			return p
		}, ErrEmptyAccessSource},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.mutate(validParcel()).Validate()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestVersion_IsTwo(t *testing.T) {
	if Version != 2 {
		t.Fatalf("Version = %d, want 2", Version)
	}
	p := validParcel()
	p.V = 1
	if err := p.Validate(); !errors.Is(err, ErrWrongVersion) {
		t.Fatalf("Validate() with V=1 = %v, want ErrWrongVersion", err)
	}
}

func TestValidate_RefusesTwoLinks(t *testing.T) {
	p := validParcel()
	p.Accesses = AccessSet{{Source: "crm"}, {Source: "hr"}}
	p.Links = []Link{
		{Name: "crm_hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "crm_id"},
		{Name: "hr_crm", LeftSource: "hr", LeftField: "crm_id", RightSource: "crm", RightField: "id"},
	}
	if err := p.Validate(); !errors.Is(err, ErrTooManyLinks) {
		t.Fatalf("Validate() = %v, want ErrTooManyLinks", err)
	}
}

func TestValidate_RefusesAnEmptyLinkSide(t *testing.T) {
	full := Link{Name: "crm_hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "hr_id"}

	tests := []struct {
		name   string
		mutate func(Link) Link
	}{
		{"left_source", func(l Link) Link { l.LeftSource = ""; return l }},
		{"left_field", func(l Link) Link { l.LeftField = ""; return l }},
		{"right_source", func(l Link) Link { l.RightSource = ""; return l }},
		{"right_field", func(l Link) Link { l.RightField = ""; return l }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := validParcel()
			p.Accesses = AccessSet{{Source: "crm"}, {Source: "hr"}}
			p.Links = []Link{tt.mutate(full)}
			if err := p.Validate(); !errors.Is(err, ErrEmptyLinkField) {
				t.Fatalf("Validate() = %v, want ErrEmptyLinkField", err)
			}
		})
	}
}

func TestValidate_RefusesASelfJoinLink(t *testing.T) {
	p := validParcel()
	p.Accesses = AccessSet{{Source: "crm"}}
	p.Links = []Link{{Name: "self", LeftSource: "crm", LeftField: "id", RightSource: "crm", RightField: "id"}}
	if err := p.Validate(); !errors.Is(err, ErrSelfJoinLink) {
		t.Fatalf("Validate() = %v, want ErrSelfJoinLink", err)
	}
}

func TestValidate_RefusesALinkNamingASourceOutsideAccesses(t *testing.T) {
	p := validParcel()
	p.Accesses = AccessSet{{Source: "crm"}}
	p.Links = []Link{{Name: "crm_hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "crm_id"}}
	if err := p.Validate(); !errors.Is(err, ErrLinkSourceUngranted) {
		t.Fatalf("Validate() = %v, want ErrLinkSourceUngranted", err)
	}
}

func TestValidate_RefusesAJoinedParcelGrantingAThirdSource(t *testing.T) {
	p := validParcel()
	p.Accesses = AccessSet{{Source: "crm"}, {Source: "hr"}, {Source: "zendesk"}}
	p.Links = []Link{{Name: "crm_hr", LeftSource: "crm", LeftField: "id", RightSource: "hr", RightField: "crm_id"}}
	if err := p.Validate(); !errors.Is(err, ErrJoinedParcelWidened) {
		t.Fatalf("Validate() = %v, want ErrJoinedParcelWidened", err)
	}
}

func TestExpired(t *testing.T) {
	exp := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	p := Parcel{Exp: exp}

	tests := []struct {
		name string
		now  time.Time
		want bool
	}{
		{"before_expiry", exp.Add(-time.Second), false},
		{"at_expiry", exp, true},
		{"after_expiry", exp.Add(time.Second), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := p.Expired(tt.now); got != tt.want {
				t.Fatalf("Expired(%v) = %v, want %v", tt.now, got, tt.want)
			}
		})
	}
}
