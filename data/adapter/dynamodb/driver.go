package dynamodb

import (
	"context"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Driver interface {
	Open(ctx context.Context, cfg DynamoConfig) (Client, error)
}

type Client interface {
	GetItem(ctx context.Context, in GetItemInput) (GetItemOutput, error)

	// At most 100 keys per table per call; the caller retries UnprocessedKeys.
	BatchGetItem(ctx context.Context, in BatchGetItemInput) (BatchGetItemOutput, error)

	Query(ctx context.Context, in QueryInput) (QueryOutput, error)

	Scan(ctx context.Context, in ScanInput) (ScanOutput, error)

	PutItem(ctx context.Context, in PutItemInput) (PutItemOutput, error)

	UpdateItem(ctx context.Context, in UpdateItemInput) (UpdateItemOutput, error)

	DeleteItem(ctx context.Context, in DeleteItemInput) (DeleteItemOutput, error)

	// At most 100 items; any condition failure aborts the whole batch.
	TransactWriteItems(ctx context.Context, in TransactWriteItemsInput) (TransactWriteItemsOutput, error)

	DescribeTable(ctx context.Context, in DescribeTableInput) (DescribeTableOutput, error)

	// Idempotent.
	Close() error
}

// Exactly one variant is set. Pointers distinguish unset from zero;
// N is a decimal string to preserve precision.
type AttrValue struct {
	S    *string
	N    *string
	B    []byte
	BOOL *bool
	NULL *bool
	L    []AttrValue
	M    map[string]AttrValue
	SS   []string
	NS   []string
	BS   [][]byte
}

type Item map[string]AttrValue

// Expression fields must be built by exprbuild.go: free-form expression
// strings are an injection risk.
type GetItemInput struct {
	TableName      string
	Key            map[string]AttrValue
	ConsistentRead bool
}

// A nil Item means not found.
type GetItemOutput struct {
	Item             Item
	ConsumedCapacity *ConsumedCapacity
}

type BatchGetItemInput struct {
	RequestItems map[string][]map[string]AttrValue
}

type BatchGetItemOutput struct {
	Responses        map[string][]Item
	UnprocessedKeys  map[string][]map[string]AttrValue
	ConsumedCapacity []ConsumedCapacity
}

type QueryInput struct {
	TableName                 string
	IndexName                 string
	KeyConditionExpression    string
	FilterExpression          string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttrValue
	ConsistentRead            bool
	Limit                     int32
	ExclusiveStartKey         map[string]AttrValue
	ScanIndexForward          *bool
}

type QueryOutput struct {
	Items []Item
	// Empty means end of results.
	LastEvaluatedKey map[string]AttrValue
	Count            int32
	ConsumedCapacity *ConsumedCapacity
}

type ScanInput struct {
	TableName                 string
	IndexName                 string
	FilterExpression          string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttrValue
	Limit                     int32
	ExclusiveStartKey         map[string]AttrValue
	Segment                   *int32
	TotalSegments             *int32
}

type ScanOutput struct {
	Items            []Item
	LastEvaluatedKey map[string]AttrValue
	Count            int32
	ConsumedCapacity *ConsumedCapacity
}

type PutItemInput struct {
	TableName                 string
	Item                      Item
	ConditionExpression       string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttrValue
}

type PutItemOutput struct {
	ConsumedCapacity *ConsumedCapacity
}

type UpdateItemInput struct {
	TableName                 string
	Key                       map[string]AttrValue
	UpdateExpression          string
	ConditionExpression       string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttrValue
}

type UpdateItemOutput struct {
	ConsumedCapacity *ConsumedCapacity
}

type DeleteItemInput struct {
	TableName                 string
	Key                       map[string]AttrValue
	ConditionExpression       string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttrValue
}

type DeleteItemOutput struct {
	ConsumedCapacity *ConsumedCapacity
}

type TransactWriteItemsInput struct {
	Items []TransactWriteItem
}

// Exactly one pointer must be non-nil.
type TransactWriteItem struct {
	Put            *PutItemInput
	Update         *UpdateItemInput
	Delete         *DeleteItemInput
	ConditionCheck *ConditionCheckInput
}

type ConditionCheckInput struct {
	TableName                 string
	Key                       map[string]AttrValue
	ConditionExpression       string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttrValue
}

type TransactWriteItemsOutput struct {
	ConsumedCapacity []ConsumedCapacity
}

type DescribeTableInput struct {
	TableName string
}

type DescribeTableOutput struct {
	Table TableDescription
}

type TableDescription struct {
	TableName              string
	TableStatus            string
	AttributeDefinitions   []AttributeDefinition
	KeySchema              []KeySchemaElement
	GlobalSecondaryIndexes []GSIDescription
	LocalSecondaryIndexes  []LSIDescription
	BillingModeSummary     *BillingModeSummary
	ProvisionedThroughput  *ProvisionedThroughputDescription
	// Approximate; DynamoDB refreshes them every few hours.
	ItemCount      int64
	TableSizeBytes int64
}

type AttributeDefinition struct {
	AttributeName string
	AttributeType string
}

type KeySchemaElement struct {
	AttributeName string
	KeyType       string
}

type GSIDescription struct {
	IndexName             string
	KeySchema             []KeySchemaElement
	Projection            Projection
	ProvisionedThroughput *ProvisionedThroughputDescription
	IndexStatus           string
}

type LSIDescription struct {
	IndexName  string
	KeySchema  []KeySchemaElement
	Projection Projection
}

type Projection struct {
	ProjectionType   string
	NonKeyAttributes []string
}

type BillingModeSummary struct {
	BillingMode string
}

type ProvisionedThroughputDescription struct {
	ReadCapacityUnits  int64
	WriteCapacityUnits int64
}

type ConsumedCapacity struct {
	TableName          string
	CapacityUnits      float64
	ReadCapacityUnits  float64
	WriteCapacityUnits float64
}

type AWSAPIErr struct {
	Code    string
	Message string
	Retry   time.Duration
}

func (e *AWSAPIErr) Error() string {
	if e == nil {
		return ""
	}
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

func (e *AWSAPIErr) ErrorCode() string {
	if e == nil {
		return ""
	}
	return e.Code
}

func (e *AWSAPIErr) RetryAfter() time.Duration {
	if e == nil {
		return 0
	}
	return e.Retry
}

func (e *AWSAPIErr) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	t, ok := target.(*AWSAPIErr)
	if !ok {
		return false
	}
	return e.Code == t.Code
}

func NewAWSAPIErr(code, message string, retry time.Duration) *AWSAPIErr {
	return &AWSAPIErr{Code: code, Message: message, Retry: retry}
}

var _ core.AdapterID = ""
