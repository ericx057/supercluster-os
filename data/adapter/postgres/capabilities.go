package postgres

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

func Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:    true,
		SupportsTransactions: true,
		ConsistencyModel:     core.ConsistencyStrong,
	}
}
