package base_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
)

func TestFamilyStubs_EmbedBaseAdapter(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		get  func() *base.BaseAdapter
	}{
		{"Relational", func() *base.BaseAdapter {
			r := &base.RelationalAdapter{BaseAdapter: &base.BaseAdapter{}}
			return r.BaseAdapter
		}},
		{"Document", func() *base.BaseAdapter {
			d := &base.DocumentAdapter{BaseAdapter: &base.BaseAdapter{}}
			return d.BaseAdapter
		}},
		{"ObjectStorage", func() *base.BaseAdapter {
			o := &base.ObjectStorageAdapter{BaseAdapter: &base.BaseAdapter{}}
			return o.BaseAdapter
		}},
		{"Http", func() *base.BaseAdapter {
			h := &base.HttpAdapter{BaseAdapter: &base.BaseAdapter{}}
			return h.BaseAdapter
		}},
		{"Rpc", func() *base.BaseAdapter {
			rpc := &base.RpcAdapter{BaseAdapter: &base.BaseAdapter{}}
			return rpc.BaseAdapter
		}},
		{"Warehouse", func() *base.BaseAdapter {
			w := &base.WarehouseAdapter{BaseAdapter: &base.BaseAdapter{}}
			return w.BaseAdapter
		}},
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			if c.get() == nil {
				t.Errorf("%s: embedded BaseAdapter pointer is nil", c.name)
			}
		})
	}
}
