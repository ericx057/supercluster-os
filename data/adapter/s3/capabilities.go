package s3

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

func s3Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  false,
		SupportsSubscriptions: false,
		SupportsSchemaWrite:   false,
		SupportsAggregation:   false,
		SupportsAsyncQuery:    false,
		MaxResultBytes:        0,
		MaxRowsPerQuery:       0,
		ConsistencyModel:      core.ConsistencyStrong, // S3 has been read-after-write consistent since 2020.
	}
}
