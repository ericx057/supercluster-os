package sdkwire_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

func TestFilterValueRoundTripEveryKind(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   core.FilterValue
	}{
		{"null", core.NewNullFilterValue()},
		{"string", core.NewStringFilterValue("hello-世界")},
		{"int64_max", core.NewInt64FilterValue(1<<62 - 1)},
		{"int64_min", core.NewInt64FilterValue(-(1 << 62))},
		{"float64_pi", core.NewFloat64FilterValue(3.141592653589793)},
		{"bool_true", core.NewBoolFilterValue(true)},
		{"bool_false", core.NewBoolFilterValue(false)},
		{"bytes_with_null_byte", core.NewBytesFilterValue([]byte{0x00, 0x01, 0x02, 0xff})},
		{"bytes_empty", core.NewBytesFilterValue([]byte{})},
		{"time_utc_with_nanos", core.NewTimeFilterValue(time.Unix(1700000000, 123_456_789).UTC())},
		{"time_epoch", core.NewTimeFilterValue(time.Unix(0, 0).UTC())},
	}

	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p, err := sdkwire.FilterValueToProto(c.in)
			if err != nil {
				t.Fatalf("FilterValueToProto: %v", err)
			}
			out, err := sdkwire.FilterValueFromProto(p)
			if err != nil {
				t.Fatalf("FilterValueFromProto: %v", err)
			}
			equalFilterValue(t, c.name, c.in, out)
		})
	}
}

func TestFilterValueBytesPreservation(t *testing.T) {
	t.Parallel()
	want := []byte{0x00, 0xff, 0xfe, 0xfd, 0x01, 0x80, 0x7f}
	in := core.NewBytesFilterValue(want)
	p, err := sdkwire.FilterValueToProto(in)
	if err != nil {
		t.Fatalf("FilterValueToProto: %v", err)
	}
	out, err := sdkwire.FilterValueFromProto(p)
	if err != nil {
		t.Fatalf("FilterValueFromProto: %v", err)
	}
	v, ok := core.UnwrapPlaintext(out)
	if !ok {
		t.Fatalf("UnwrapPlaintext: ok=false")
	}
	got, ok := v.([]byte)
	if !ok {
		t.Fatalf("UnwrapPlaintext: type=%T; want []byte", v)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("bytes mismatch: got=%x want=%x", got, want)
	}
}

func TestFilterDocRoundTripNestedTrees(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   core.FilterDoc
	}{
		{
			name: "empty_root",
			in:   core.FilterDoc{Root: core.FilterNode{}},
		},
		{
			name: "single_eq_leaf",
			in: core.FilterDoc{Root: core.FilterNode{
				Op:     core.FilterOpEq,
				Field:  "name",
				Values: []core.FilterValue{core.NewStringFilterValue("alice")},
			}},
		},
		{
			name: "nested_and_or_not",
			in: core.FilterDoc{Root: core.FilterNode{
				Op: core.FilterOpAnd,
				Children: []core.FilterNode{
					{
						Op: core.FilterOpOr,
						Children: []core.FilterNode{
							{
								Op:     core.FilterOpEq,
								Field:  "country",
								Values: []core.FilterValue{core.NewStringFilterValue("US")},
							},
							{
								Op:     core.FilterOpEq,
								Field:  "country",
								Values: []core.FilterValue{core.NewStringFilterValue("CA")},
							},
						},
					},
					{
						Op: core.FilterOpNot,
						Children: []core.FilterNode{
							{
								Op:     core.FilterOpEq,
								Field:  "deleted",
								Values: []core.FilterValue{core.NewBoolFilterValue(true)},
							},
						},
					},
				},
			}},
		},
		{
			name: "in_with_multiple_values",
			in: core.FilterDoc{Root: core.FilterNode{
				Op:    core.FilterOpIn,
				Field: "id",
				Values: []core.FilterValue{
					core.NewInt64FilterValue(1),
					core.NewInt64FilterValue(2),
					core.NewInt64FilterValue(3),
				},
			}},
		},
		{
			name: "exists_no_values",
			in: core.FilterDoc{Root: core.FilterNode{
				Op:    core.FilterOpExists,
				Field: "metadata.tag",
			}},
		},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			p, err := sdkwire.FilterDocToProto(c.in)
			if err != nil {
				t.Fatalf("FilterDocToProto: %v", err)
			}
			out, err := sdkwire.FilterDocFromProto(p)
			if err != nil {
				t.Fatalf("FilterDocFromProto: %v", err)
			}
			equalFilterDoc(t, c.name, c.in, out)
		})
	}
}

func TestFilterDocRoundTripRegexLeaf(t *testing.T) {
	t.Parallel()
	in := core.FilterDoc{Root: core.FilterNode{
		Op:    core.FilterOpRegex,
		Field: "email",
		Values: []core.FilterValue{
			core.NewStringFilterValue("^.+@example\\.com$"),
		},
	}}
	p, err := sdkwire.FilterDocToProto(in)
	if err != nil {
		t.Fatalf("FilterDocToProto: %v", err)
	}
	out, err := sdkwire.FilterDocFromProto(p)
	if err != nil {
		t.Fatalf("FilterDocFromProto: %v", err)
	}
	equalFilterDoc(t, "regex", in, out)
}

func TestFilterDocRoundTripBetweenLeaf(t *testing.T) {
	t.Parallel()
	in := core.FilterDoc{Root: core.FilterNode{
		Op:    core.FilterOpBetween,
		Field: "age",
		Values: []core.FilterValue{
			core.NewInt64FilterValue(18),
			core.NewInt64FilterValue(65),
		},
	}}
	p, err := sdkwire.FilterDocToProto(in)
	if err != nil {
		t.Fatalf("FilterDocToProto: %v", err)
	}
	out, err := sdkwire.FilterDocFromProto(p)
	if err != nil {
		t.Fatalf("FilterDocFromProto: %v", err)
	}
	equalFilterDoc(t, "between", in, out)
}

func TestFilterValueFromProtoNil(t *testing.T) {
	t.Parallel()
	_, err := sdkwire.FilterValueFromProto(nil)
	if err == nil {
		t.Fatalf("FilterValueFromProto(nil): expected error; got nil")
	}
}

func TestFilterDocFromProtoNil(t *testing.T) {
	t.Parallel()
	_, err := sdkwire.FilterDocFromProto(nil)
	if err == nil {
		t.Fatalf("FilterDocFromProto(nil): expected error; got nil")
	}
}
