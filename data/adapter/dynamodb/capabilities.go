package dynamodb

import "github.com/ericx057/supercluster-dataplane/data/adapter/core"

const dynamoMaxResultBytes int64 = 5 * 1024 * 1024

func (a *DynamoDBAdapter) Capabilities() core.Capabilities {
	return core.Capabilities{
		SupportsStreaming:     true,
		SupportsTransactions:  true,
		SupportsSubscriptions: false,
		SupportsAggregation:   false,
		MaxResultBytes:        dynamoMaxResultBytes,
		ConsistencyModel:      core.ConsistencyStrong,
	}
}
