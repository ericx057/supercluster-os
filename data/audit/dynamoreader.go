package audit

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type DynamoQueryAPI interface {
	Query(ctx context.Context, in *dynamodb.QueryInput, opts ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

const DefaultReadCeiling = 25_000

var ErrChainTooLargeToRead = errors.New("audit: tenant chain exceeds the reader's ceiling")

type DynamoReader struct {
	client  DynamoQueryAPI
	table   string
	ceiling int
}

func NewDynamoReader(c DynamoQueryAPI, table string, ceiling int) (*DynamoReader, error) {
	if c == nil {
		return nil, errors.New("audit: NewDynamoReader requires a client")
	}
	if table == "" {
		return nil, errors.New("audit: NewDynamoReader requires a table")
	}
	if ceiling <= 0 {
		ceiling = DefaultReadCeiling
	}
	return &DynamoReader{client: c, table: table, ceiling: ceiling}, nil
}

func NewDynamoTenantReader(ctx context.Context, table, region, endpoint string, ceiling int) (*DynamoReader, error) {
	cli, err := newDynamoClient(ctx, region, endpoint)
	if err != nil {
		return nil, err
	}
	return NewDynamoReader(cli, table, ceiling)
}

func (r *DynamoReader) Envelopes(ctx context.Context, tenant string) ([]Envelope, error) {
	var out []Envelope
	err := r.EachEnvelope(ctx, tenant, func(_ int, env Envelope) bool {
		out = append(out, env)
		return len(out) <= r.ceiling
	})
	if err != nil {
		return out, err
	}
	if len(out) > r.ceiling {
		return nil, fmt.Errorf("audit: tenant %s has more than %d records: %w",
			tenant, r.ceiling, ErrChainTooLargeToRead)
	}
	return out, nil
}

func (r *DynamoReader) EachEnvelope(ctx context.Context, tenant string, fn func(ordinal int, env Envelope) bool) error {
	ordinal := 0
	return r.EachRecord(ctx, tenant, func(_ string, env Envelope) bool {
		keep := fn(ordinal, env)
		ordinal++
		return keep
	})
}

func (r *DynamoReader) EachRecord(ctx context.Context, tenant string, fn func(string, Envelope) bool) error {
	if tenant == "" {
		return errors.New("audit: EachEnvelope requires a tenant")
	}
	var start map[string]types.AttributeValue
	for {
		page, err := r.client.Query(ctx, &dynamodb.QueryInput{
			TableName:              aws.String(r.table),
			IndexName:              aws.String(tenantIndex),
			KeyConditionExpression: aws.String("#t = :t"),
			ExpressionAttributeNames: map[string]string{
				"#t": tenantAttr,
			},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":t": &types.AttributeValueMemberS{Value: tenant},
			},
			ScanIndexForward:  aws.Bool(true),
			ExclusiveStartKey: start,
		})
		if err != nil {
			return fmt.Errorf("audit: dynamo read tenant %s: %w", tenant, err)
		}
		for _, item := range page.Items {
			env, decodeErr := envelopeFromItem(item)
			if decodeErr != nil {
				return fmt.Errorf("audit: dynamo record %s: %w", itemPosition(item), decodeErr)
			}
			pk, pkOK := item[partitionKeyAttr].(*types.AttributeValueMemberS)
			seq, seqOK := item[sortKeyAttr].(*types.AttributeValueMemberN)
			if !pkOK || !seqOK || pk == nil || seq == nil || pk.Value == "" {
				return errors.New("audit: dynamo record missing primary key")
			}
			seqNum, err := strconv.ParseInt(seq.Value, 10, 64)
			if err != nil || seqNum < 0 {
				return errors.New("audit: dynamo record invalid sequence")
			}
			recordID := hex.EncodeToString([]byte(pk.Value)) + "/" + strconv.FormatInt(seqNum, 10)
			keep := fn(recordID, env)
			if !keep {
				return nil
			}
		}
		start = page.LastEvaluatedKey
		if len(start) == 0 {
			return nil
		}
	}
}

func envelopeFromItem(item map[string]types.AttributeValue) (Envelope, error) {
	raw, ok := item[payloadAttr].(*types.AttributeValueMemberB)
	if !ok || raw == nil {
		return Envelope{}, fmt.Errorf("audit: dynamo item has no %q attribute", payloadAttr)
	}
	var env Envelope
	if err := json.Unmarshal(raw.Value, &env); err != nil {
		return Envelope{}, fmt.Errorf("audit: dynamo decode envelope: %w", err)
	}
	return env, nil
}

func itemPosition(item map[string]types.AttributeValue) string {
	pk, _ := item[partitionKeyAttr].(*types.AttributeValueMemberS)
	seq, _ := item[sortKeyAttr].(*types.AttributeValueMemberN)
	stream, pos := "?", "?"
	if pk != nil {
		stream = pk.Value
	}
	if seq != nil {
		if n, err := strconv.ParseInt(seq.Value, 10, 64); err == nil {
			pos = strconv.FormatInt(n, 10)
		}
	}
	return stream + "#" + pos
}
