//go:build snowflake_sdk

package snowflake

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	gosnowflake "github.com/snowflakedb/gosnowflake/v2"
)

func TestTranslateMapsRealSDKError(t *testing.T) {
	cases := []struct {
		err  error
		want core.ErrorCode
	}{
		{&gosnowflake.SnowflakeError{Number: 390100, SQLState: "08004"}, core.PERMISSION_DENIED},
		{fmt.Errorf("query: %w", &gosnowflake.SnowflakeError{Number: 2003, SQLState: "02000"}), core.SCHEMA_NOT_FOUND},
		{&gosnowflake.SnowflakeError{Number: 604}, core.QUERY_TIMEOUT},
	}
	for _, tc := range cases {
		var ce *core.Error
		if !errors.As(Translate(tc.err), &ce) || ce.Code != tc.want {
			t.Errorf("Translate(%v) = %v, want %v", tc.err, ce, tc.want)
		}
	}
}
