package core_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestClassifyColumnByName(t *testing.T) {
	cases := []struct {
		column   string
		sqlType  string
		wantTier core.Sensitivity
		wantCat  string
		minConf  float64
	}{
		{"ssn", "text", core.SensitivityRestricted, "SSN", 0.9},
		{"social_security_number", "text", core.SensitivityRestricted, "SSN", 0.9},
		{"email", "varchar", core.SensitivityConfidential, "EMAIL", 0.9},
		{"email_address", "varchar", core.SensitivityConfidential, "EMAIL", 0.9},
		{"date_of_birth", "date", core.SensitivityConfidential, "DOB", 0.8},
		{"dob", "date", core.SensitivityConfidential, "DOB", 0.8},
		{"card_number", "text", core.SensitivityRestricted, "CARD", 0.9},
		{"phone", "varchar", core.SensitivityConfidential, "PHONE", 0.8},
		{"salary", "numeric", core.SensitivityConfidential, "COMPENSATION", 0.8},
		{"customer_id", "bigint", core.SensitivityInternal, "", 0.0},
		{"city", "varchar", core.SensitivityInternal, "", 0.0},
	}
	for _, tc := range cases {
		t.Run(tc.column, func(t *testing.T) {
			tier, cat, conf := core.ClassifyColumn("customers", tc.column, tc.sqlType)
			if tier != tc.wantTier {
				t.Errorf("tier = %v, want %v", tier, tc.wantTier)
			}
			if cat != tc.wantCat {
				t.Errorf("category = %q, want %q", cat, tc.wantCat)
			}
			if conf < tc.minConf {
				t.Errorf("confidence = %v, want >= %v", conf, tc.minConf)
			}
		})
	}
}

func TestClassifyDoesNotMatchOnSubstrings(t *testing.T) {
	for _, name := range []string{"processed_on", "latency_ms", "recipient_id", "company_panel"} {
		t.Run(name, func(t *testing.T) {
			tier, cat, _ := core.ClassifyColumn("t", name, "bigint")
			if cat != "" || tier != core.SensitivityInternal {
				t.Fatalf("%q matched %q at %v; a rule token must not match inside a word", name, cat, tier)
			}
		})
	}
}

func TestClassifyIsCaseAndSeparatorInsensitive(t *testing.T) {
	for _, name := range []string{"EmailAddress", "EMAIL_ADDRESS", "email-address", "emailAddress"} {
		_, cat, _ := core.ClassifyColumn("t", name, "varchar")
		if cat != "EMAIL" {
			t.Errorf("%q classified as %q, want EMAIL", name, cat)
		}
	}
}

func TestUnknownFreeTextIsFlaggedForReview(t *testing.T) {
	_, cat, conf := core.ClassifyColumn("t", "notes", "text")
	if cat != "UNREADABLE" {
		t.Fatalf("category = %q, want UNREADABLE", cat)
	}
	if conf != 0 {
		t.Fatalf("confidence = %v, want 0 for a column we cannot read", conf)
	}
}

func TestClassifyObjectTakesTheMaximum(t *testing.T) {
	got := core.ClassifyObject([]core.Sensitivity{
		core.SensitivityInternal, core.SensitivityRestricted, core.SensitivityConfidential,
	})
	if got != core.SensitivityRestricted {
		t.Fatalf("ClassifyObject = %v, want RESTRICTED", got)
	}
}

func TestClassifyObjectOfNoColumnsIsInternal(t *testing.T) {
	if got := core.ClassifyObject(nil); got != core.SensitivityInternal {
		t.Fatalf("ClassifyObject(nil) = %v, want INTERNAL", got)
	}
}
