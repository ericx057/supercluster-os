package sdkwire_test

import (
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

func TestQueryRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   core.Query
	}{
		{
			name: "empty",
			in:   core.Query{},
		},
		{
			name: "operation_unspecified",
			in: core.Query{
				Source:    "src-1",
				Operation: core.OperationUnspecified,
				Target:    "tbl",
			},
		},
		{
			name: "empty_filter_root",
			in: core.Query{
				Source:    "src-1",
				Operation: core.OperationSelect,
				Target:    "tbl",
				Filter:    core.FilterDoc{Root: core.FilterNode{}},
			},
		},
		{
			name: "full_with_eq_and_node",
			in: core.Query{
				Source:    "postgres-prod",
				Operation: core.OperationSelect,
				Target:    "users",
				Filter: core.FilterDoc{
					Root: core.FilterNode{
						Op: core.FilterOpAnd,
						Children: []core.FilterNode{
							{
								Op:    core.FilterOpEq,
								Field: "tenant_id",
								Values: []core.FilterValue{
									core.NewStringFilterValue("acme"),
								},
							},
							{
								Op:    core.FilterOpGt,
								Field: "age",
								Values: []core.FilterValue{
									core.NewInt64FilterValue(18),
								},
							},
						},
					},
				},
				Projection: []string{"id", "email"},
			},
		},
		{
			name: "all_filter_value_kinds_in_parameters",
			in: core.Query{
				Source:    "src-1",
				Operation: core.OperationGet,
				Target:    "tbl",
				Parameters: map[string]core.FilterValue{
					"p_null":   core.NewNullFilterValue(),
					"p_string": core.NewStringFilterValue("hello"),
					"p_int":    core.NewInt64FilterValue(42),
					"p_float":  core.NewFloat64FilterValue(3.14159),
					"p_bool":   core.NewBoolFilterValue(true),
					"p_bytes":  core.NewBytesFilterValue([]byte{0x00, 0x01, 0xff, 0xfe}),
					"p_time":   core.NewTimeFilterValue(time.Unix(1700000000, 123_456_789).UTC()),
				},
			},
		},
		{
			name: "ordering_pagination_cursor_deadline_consistency",
			in: core.Query{
				Source:    "src-1",
				Operation: core.OperationScan,
				Target:    "events",
				OrderBy: []core.SortClause{
					{Field: "ts", Direction: core.SortDesc},
					{Field: "id", Direction: core.SortAsc},
				},
				Limit:       100,
				Offset:      50,
				Cursor:      "opaque-token-abc123",
				Deadline:    250 * time.Millisecond,
				Consistency: core.ConsistencyStrong,
			},
		},
		{
			name: "deadline_zero_consistency_eventual",
			in: core.Query{
				Source:      "src-1",
				Operation:   core.OperationCount,
				Target:      "tbl",
				Consistency: core.ConsistencyEventual,
			},
		},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p, err := sdkwire.QueryToProto(c.in)
			if err != nil {
				t.Fatalf("QueryToProto: %v", err)
			}
			out, err := sdkwire.QueryFromProto(p)
			if err != nil {
				t.Fatalf("QueryFromProto: %v", err)
			}
			equalQuery(t, "round_trip", c.in, out)
		})
	}
}

func TestQueryFromProtoNil(t *testing.T) {
	t.Parallel()
	_, err := sdkwire.QueryFromProto(nil)
	if err == nil {
		t.Fatalf("QueryFromProto(nil): expected error; got nil")
	}
}
