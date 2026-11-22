package audit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var ErrChainPositionOccupied = errors.New("audit: dynamo chain position already occupied")

type OccupiedError struct {
	Stream   string
	Position int64
	Occupant *Envelope
}

func (e *OccupiedError) Error() string {
	return fmt.Sprintf("audit: stream %s position %d: %v", e.Stream, e.Position, ErrChainPositionOccupied)
}

func (e *OccupiedError) Unwrap() error { return ErrChainPositionOccupied }

type DynamoAPI interface {
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
}

type DynamoSink struct {
	client DynamoAPI
	table  string
	stream string

	mu  sync.Mutex
	seq int64
}

func NewDynamoSink(c DynamoAPI, table, stream string) (*DynamoSink, error) {
	if c == nil {
		return nil, errors.New("audit: NewDynamoSink requires a client")
	}
	if table == "" {
		return nil, errors.New("audit: NewDynamoSink requires a table")
	}
	if stream == "" {
		return nil, errors.New("audit: NewDynamoSink requires a stream id")
	}
	return &DynamoSink{client: c, table: table, stream: stream}, nil
}

const (
	partitionKeyAttr = "pk"
	sortKeyAttr      = "seq"
)

const (
	tenantAttr    = "tenant"
	timestampAttr = "ts"
	payloadAttr   = "envelope"
	tenantIndex   = "tenant-ts-index"
)

const appendOnlyCondition = "attribute_not_exists(" + partitionKeyAttr + ") AND attribute_not_exists(" + sortKeyAttr + ")"

func (s *DynamoSink) Append(ctx context.Context, env Envelope) error {
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("audit: dynamo marshal envelope: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	seq := s.seq
	_, err = s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(s.table),
		Item: map[string]types.AttributeValue{
			partitionKeyAttr: &types.AttributeValueMemberS{Value: s.stream},
			sortKeyAttr:      &types.AttributeValueMemberN{Value: strconv.FormatInt(seq, 10)},
			tenantAttr:       &types.AttributeValueMemberS{Value: env.Tenant},
			// UnixNano so the GSI range key sorts numerically.
			timestampAttr: &types.AttributeValueMemberN{Value: strconv.FormatInt(env.Timestamp.UTC().UnixNano(), 10)},
			payloadAttr:   &types.AttributeValueMemberB{Value: body},
		},
		ConditionExpression:                 aws.String(appendOnlyCondition),
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err != nil {
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) {
			s.seq++
			oe := &OccupiedError{Stream: s.stream, Position: seq}
			if b, ok := ccf.Item[payloadAttr].(*types.AttributeValueMemberB); ok {
				var occupant Envelope
				if json.Unmarshal(b.Value, &occupant) == nil {
					oe.Occupant = &occupant
				}
			}
			return oe
		}
		return fmt.Errorf("audit: dynamo append: %w", err)
	}
	s.seq++
	return nil
}

const bootStreamIDRandBytes = 8

func newBootStreamID(service string) (string, error) {
	b := make([]byte, bootStreamIDRandBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("audit: boot stream id: %w", err)
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}
	if service == "" {
		service = "unknown-service"
	}
	return service + "#" + host + "#" + hex.EncodeToString(b), nil
}

func newDynamoClient(ctx context.Context, region, endpoint string) (*dynamodb.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("audit: dynamo aws config: %w", err)
	}
	return dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
	}), nil
}
