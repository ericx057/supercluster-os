//go:build !snowflake_sdk

package snowflake

func sdkErrorCodes(error) (int, string, bool) { return 0, "", false }
