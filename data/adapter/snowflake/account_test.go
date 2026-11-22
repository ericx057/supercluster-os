package snowflake

import "testing"

func TestSplitAccountRegion(t *testing.T) {
	for _, tc := range []struct{ account, region, wantAccount, wantRegion string }{
		{"orgname-acct", "", "orgname-acct", ""},
		{"xy12345.us-east-2.aws", "", "xy12345", "us-east-2.aws"},
		{"xy12345.us-west-2", "", "xy12345", ""},
		{"xy12345.eu-west-1", "ap-south-1", "xy12345", "ap-south-1"},
	} {
		a, r := splitAccountRegion(tc.account, tc.region)
		if a != tc.wantAccount || r != tc.wantRegion {
			t.Errorf("splitAccountRegion(%q, %q) = %q, %q; want %q, %q",
				tc.account, tc.region, a, r, tc.wantAccount, tc.wantRegion)
		}
	}
}

func TestHost(t *testing.T) {
	for _, tc := range []struct{ account, region, host, want string }{
		{"orgname-acct", "", "", "orgname-acct.snowflakecomputing.com"},
		{"xy12345.us-east-2.aws", "", "", "xy12345.us-east-2.aws.snowflakecomputing.com"},
		{"xy12345.us-west-2", "", "", "xy12345.snowflakecomputing.com"},
		{"xy12345", "cn-north-1.aws", "", "xy12345.cn-north-1.aws.snowflakecomputing.cn"},
		{"acme", "", "acme.privatelink.snowflakecomputing.com", "acme.privatelink.snowflakecomputing.com"},
		{"", "", "", ""},
	} {
		if got := Host(tc.account, tc.region, tc.host); got != tc.want {
			t.Errorf("Host(%q, %q, %q) = %q, want %q", tc.account, tc.region, tc.host, got, tc.want)
		}
	}
}
