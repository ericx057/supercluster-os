package mongodb

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

const maxRowsPerQuery = 100000

func (a *MongoDBAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  true,
		SupportsSubscriptions: false,
		SupportsAggregation:   true,
		MaxRowsPerQuery:       maxRowsPerQuery,
		ConsistencyModel:      core.ConsistencyStrong,
	}
}
