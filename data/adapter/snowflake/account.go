package snowflake

import "strings"

const (
	regionWithoutHostSegment = "us-west-2"
	chinaRegionPrefix        = "cn-"
	globalDomain             = ".snowflakecomputing.com"
	chinaDomain              = ".snowflakecomputing.cn"
)

// Mirrors gosnowflake's ParseDSN: a dotted account would otherwise go out as ACCOUNT_NAME and the JWT issuer.
// regionWithoutHostSegment has no region segment in its hostname; an explicit region wins.
func splitAccountRegion(account, region string) (string, string) {
	locator, inAccount, ok := strings.Cut(account, ".")
	if !ok {
		return account, region
	}
	if region == "" && !strings.EqualFold(inAccount, regionWithoutHostSegment) {
		region = inAccount
	}
	return locator, region
}

// Empty when there is neither a host nor an account.
func Host(account, region, host string) string {
	if host != "" {
		return host
	}
	if account == "" {
		return ""
	}
	locator, region := splitAccountRegion(account, region)
	if region == "" {
		return locator + globalDomain
	}
	domain := globalDomain
	if strings.HasPrefix(strings.ToLower(region), chinaRegionPrefix) {
		domain = chinaDomain
	}
	return locator + "." + region + domain
}
