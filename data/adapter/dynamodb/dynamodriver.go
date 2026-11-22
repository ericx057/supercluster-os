//go:build integration

package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
)

var (
	_ Driver = (*realDriver)(nil)
	_ Client = (*realClient)(nil)
)

type SecretsResolver interface {
	Resolve(ctx context.Context, secretRef string) (accessKey, secretKey, sessionToken string, err error)
}

// Pass nil for resolver when the auth mode is IAM only.
func NewRealDriver(resolver SecretsResolver) Driver {
	return &realDriver{resolver: resolver}
}

type realDriver struct {
	resolver SecretsResolver
}

func (d *realDriver) Open(ctx context.Context, cfg DynamoConfig) (Client, error) {
	awsCfg, err := d.buildAWSConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("dynamodb_real_driver_aws_config: %w", err)
	}
	clientOpts := []func(*dynamodb.Options){}
	if cfg.Endpoint != "" {
		endpoint := cfg.Endpoint
		clientOpts = append(clientOpts, func(o *dynamodb.Options) {
			o.BaseEndpoint = aws.String(endpoint)
		})
	}
	return &realClient{sdk: dynamodb.NewFromConfig(awsCfg, clientOpts...)}, nil
}

func (d *realDriver) buildAWSConfig(ctx context.Context, cfg DynamoConfig) (aws.Config, error) {
	loaders := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}
	switch cfg.AuthMode {
	case AuthIAM:
	case AuthStatic:
		if d.resolver == nil {
			return aws.Config{}, errors.New("static auth requires SecretsResolver")
		}
		ak, sk, st, rerr := d.resolver.Resolve(ctx, cfg.SecretRef)
		if rerr != nil {
			return aws.Config{}, fmt.Errorf("secret_ref_resolve: %w", rerr)
		}
		loaders = append(loaders, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(ak, sk, st),
		))
	case AuthAssumeRole:
		baseCfg, berr := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(cfg.Region))
		if berr != nil {
			return aws.Config{}, fmt.Errorf("assume_role_base_config: %w", berr)
		}
		stsClient := sts.NewFromConfig(baseCfg)
		provider := stscreds.NewAssumeRoleProvider(stsClient, cfg.RoleARN, func(o *stscreds.AssumeRoleOptions) {
			if cfg.ExternalID != "" {
				o.ExternalID = aws.String(cfg.ExternalID)
			}
			if cfg.SessionName != "" {
				o.RoleSessionName = cfg.SessionName
			}
		})
		loaders = append(loaders, awsconfig.WithCredentialsProvider(aws.NewCredentialsCache(provider)))
	default:
		return aws.Config{}, fmt.Errorf("unknown auth_mode: %q", cfg.AuthMode)
	}
	return awsconfig.LoadDefaultConfig(ctx, loaders...)
}

type realClient struct {
	sdk *dynamodb.Client
}

func (c *realClient) Close() error { return nil } // The SDK manages its own pool.

func (c *realClient) GetItem(ctx context.Context, in GetItemInput) (GetItemOutput, error) {
	out, err := c.sdk.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(in.TableName),
		Key:            toSDKKey(in.Key),
		ConsistentRead: aws.Bool(in.ConsistentRead),
	})
	if err != nil {
		return GetItemOutput{}, classifyAWS(err)
	}
	return GetItemOutput{
		Item:             toSeamItem(out.Item),
		ConsumedCapacity: toSeamCapacity(out.ConsumedCapacity),
	}, nil
}

func (c *realClient) BatchGetItem(ctx context.Context, in BatchGetItemInput) (BatchGetItemOutput, error) {
	req := map[string]ddbtypes.KeysAndAttributes{}
	for table, keys := range in.RequestItems {
		ks := make([]map[string]ddbtypes.AttributeValue, 0, len(keys))
		for _, k := range keys {
			ks = append(ks, toSDKKey(k))
		}
		req[table] = ddbtypes.KeysAndAttributes{Keys: ks}
	}
	out, err := c.sdk.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
	if err != nil {
		return BatchGetItemOutput{}, classifyAWS(err)
	}
	resp := map[string][]Item{}
	for table, rows := range out.Responses {
		dst := make([]Item, 0, len(rows))
		for _, r := range rows {
			dst = append(dst, toSeamItem(r))
		}
		resp[table] = dst
	}
	un := map[string][]map[string]AttrValue{}
	for table, ka := range out.UnprocessedKeys {
		ks := make([]map[string]AttrValue, 0, len(ka.Keys))
		for _, k := range ka.Keys {
			ks = append(ks, toSeamItem(k))
		}
		un[table] = ks
	}
	caps := make([]ConsumedCapacity, 0, len(out.ConsumedCapacity))
	for _, cc := range out.ConsumedCapacity {
		if p := toSeamCapacity(&cc); p != nil {
			caps = append(caps, *p)
		}
	}
	return BatchGetItemOutput{Responses: resp, UnprocessedKeys: un, ConsumedCapacity: caps}, nil
}

func (c *realClient) Query(ctx context.Context, in QueryInput) (QueryOutput, error) {
	sdkIn := &dynamodb.QueryInput{
		TableName:                 aws.String(in.TableName),
		KeyConditionExpression:    nilIfEmpty(in.KeyConditionExpression),
		FilterExpression:          nilIfEmpty(in.FilterExpression),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSDKValues(in.ExpressionAttributeValues),
		ConsistentRead:            aws.Bool(in.ConsistentRead),
		ScanIndexForward:          in.ScanIndexForward,
	}
	if in.IndexName != "" {
		sdkIn.IndexName = aws.String(in.IndexName)
	}
	if in.Limit > 0 {
		sdkIn.Limit = aws.Int32(in.Limit)
	}
	if len(in.ExclusiveStartKey) > 0 {
		sdkIn.ExclusiveStartKey = toSDKKey(in.ExclusiveStartKey)
	}
	out, err := c.sdk.Query(ctx, sdkIn)
	if err != nil {
		return QueryOutput{}, classifyAWS(err)
	}
	items := make([]Item, 0, len(out.Items))
	for _, it := range out.Items {
		items = append(items, toSeamItem(it))
	}
	return QueryOutput{
		Items:            items,
		LastEvaluatedKey: toSeamItem(out.LastEvaluatedKey),
		Count:            out.Count,
		ConsumedCapacity: toSeamCapacity(out.ConsumedCapacity),
	}, nil
}

func (c *realClient) Scan(ctx context.Context, in ScanInput) (ScanOutput, error) {
	sdkIn := &dynamodb.ScanInput{
		TableName:                 aws.String(in.TableName),
		FilterExpression:          nilIfEmpty(in.FilterExpression),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSDKValues(in.ExpressionAttributeValues),
		Segment:                   in.Segment,
		TotalSegments:             in.TotalSegments,
	}
	if in.IndexName != "" {
		sdkIn.IndexName = aws.String(in.IndexName)
	}
	if in.Limit > 0 {
		sdkIn.Limit = aws.Int32(in.Limit)
	}
	if len(in.ExclusiveStartKey) > 0 {
		sdkIn.ExclusiveStartKey = toSDKKey(in.ExclusiveStartKey)
	}
	out, err := c.sdk.Scan(ctx, sdkIn)
	if err != nil {
		return ScanOutput{}, classifyAWS(err)
	}
	items := make([]Item, 0, len(out.Items))
	for _, it := range out.Items {
		items = append(items, toSeamItem(it))
	}
	return ScanOutput{
		Items:            items,
		LastEvaluatedKey: toSeamItem(out.LastEvaluatedKey),
		Count:            out.Count,
		ConsumedCapacity: toSeamCapacity(out.ConsumedCapacity),
	}, nil
}

func (c *realClient) PutItem(ctx context.Context, in PutItemInput) (PutItemOutput, error) {
	sdkIn := &dynamodb.PutItemInput{
		TableName:                 aws.String(in.TableName),
		Item:                      toSDKItem(in.Item),
		ConditionExpression:       nilIfEmpty(in.ConditionExpression),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSDKValues(in.ExpressionAttributeValues),
	}
	out, err := c.sdk.PutItem(ctx, sdkIn)
	if err != nil {
		return PutItemOutput{}, classifyAWS(err)
	}
	return PutItemOutput{ConsumedCapacity: toSeamCapacity(out.ConsumedCapacity)}, nil
}

func (c *realClient) UpdateItem(ctx context.Context, in UpdateItemInput) (UpdateItemOutput, error) {
	sdkIn := &dynamodb.UpdateItemInput{
		TableName:                 aws.String(in.TableName),
		Key:                       toSDKKey(in.Key),
		UpdateExpression:          nilIfEmpty(in.UpdateExpression),
		ConditionExpression:       nilIfEmpty(in.ConditionExpression),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSDKValues(in.ExpressionAttributeValues),
	}
	out, err := c.sdk.UpdateItem(ctx, sdkIn)
	if err != nil {
		return UpdateItemOutput{}, classifyAWS(err)
	}
	return UpdateItemOutput{ConsumedCapacity: toSeamCapacity(out.ConsumedCapacity)}, nil
}

func (c *realClient) DeleteItem(ctx context.Context, in DeleteItemInput) (DeleteItemOutput, error) {
	sdkIn := &dynamodb.DeleteItemInput{
		TableName:                 aws.String(in.TableName),
		Key:                       toSDKKey(in.Key),
		ConditionExpression:       nilIfEmpty(in.ConditionExpression),
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: toSDKValues(in.ExpressionAttributeValues),
	}
	out, err := c.sdk.DeleteItem(ctx, sdkIn)
	if err != nil {
		return DeleteItemOutput{}, classifyAWS(err)
	}
	return DeleteItemOutput{ConsumedCapacity: toSeamCapacity(out.ConsumedCapacity)}, nil
}

func (c *realClient) TransactWriteItems(ctx context.Context, in TransactWriteItemsInput) (TransactWriteItemsOutput, error) {
	items := make([]ddbtypes.TransactWriteItem, 0, len(in.Items))
	for _, it := range in.Items {
		var twi ddbtypes.TransactWriteItem
		switch {
		case it.Put != nil:
			twi.Put = &ddbtypes.Put{
				TableName:                 aws.String(it.Put.TableName),
				Item:                      toSDKItem(it.Put.Item),
				ConditionExpression:       nilIfEmpty(it.Put.ConditionExpression),
				ExpressionAttributeNames:  it.Put.ExpressionAttributeNames,
				ExpressionAttributeValues: toSDKValues(it.Put.ExpressionAttributeValues),
			}
		case it.Update != nil:
			twi.Update = &ddbtypes.Update{
				TableName:                 aws.String(it.Update.TableName),
				Key:                       toSDKKey(it.Update.Key),
				UpdateExpression:          aws.String(it.Update.UpdateExpression),
				ConditionExpression:       nilIfEmpty(it.Update.ConditionExpression),
				ExpressionAttributeNames:  it.Update.ExpressionAttributeNames,
				ExpressionAttributeValues: toSDKValues(it.Update.ExpressionAttributeValues),
			}
		case it.Delete != nil:
			twi.Delete = &ddbtypes.Delete{
				TableName:                 aws.String(it.Delete.TableName),
				Key:                       toSDKKey(it.Delete.Key),
				ConditionExpression:       nilIfEmpty(it.Delete.ConditionExpression),
				ExpressionAttributeNames:  it.Delete.ExpressionAttributeNames,
				ExpressionAttributeValues: toSDKValues(it.Delete.ExpressionAttributeValues),
			}
		case it.ConditionCheck != nil:
			twi.ConditionCheck = &ddbtypes.ConditionCheck{
				TableName:                 aws.String(it.ConditionCheck.TableName),
				Key:                       toSDKKey(it.ConditionCheck.Key),
				ConditionExpression:       aws.String(it.ConditionCheck.ConditionExpression),
				ExpressionAttributeNames:  it.ConditionCheck.ExpressionAttributeNames,
				ExpressionAttributeValues: toSDKValues(it.ConditionCheck.ExpressionAttributeValues),
			}
		}
		items = append(items, twi)
	}
	out, err := c.sdk.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
	if err != nil {
		return TransactWriteItemsOutput{}, classifyAWS(err)
	}
	caps := make([]ConsumedCapacity, 0, len(out.ConsumedCapacity))
	for _, cc := range out.ConsumedCapacity {
		if p := toSeamCapacity(&cc); p != nil {
			caps = append(caps, *p)
		}
	}
	return TransactWriteItemsOutput{ConsumedCapacity: caps}, nil
}

func (c *realClient) DescribeTable(ctx context.Context, in DescribeTableInput) (DescribeTableOutput, error) {
	out, err := c.sdk.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(in.TableName)})
	if err != nil {
		return DescribeTableOutput{}, classifyAWS(err)
	}
	if out.Table == nil {
		return DescribeTableOutput{}, nil
	}
	return DescribeTableOutput{Table: toSeamTable(out.Table)}, nil
}

func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return aws.String(s)
}

func toSDKKey(k map[string]AttrValue) map[string]ddbtypes.AttributeValue {
	if k == nil {
		return nil
	}
	out := make(map[string]ddbtypes.AttributeValue, len(k))
	for n, v := range k {
		out[n] = toSDKAttr(v)
	}
	return out
}

func toSDKItem(it Item) map[string]ddbtypes.AttributeValue {
	return toSDKKey(map[string]AttrValue(it))
}

func toSDKValues(v map[string]AttrValue) map[string]ddbtypes.AttributeValue {
	return toSDKKey(v)
}

func toSDKAttr(v AttrValue) ddbtypes.AttributeValue {
	switch {
	case v.S != nil:
		return &ddbtypes.AttributeValueMemberS{Value: *v.S}
	case v.N != nil:
		return &ddbtypes.AttributeValueMemberN{Value: *v.N}
	case v.B != nil:
		return &ddbtypes.AttributeValueMemberB{Value: v.B}
	case v.BOOL != nil:
		return &ddbtypes.AttributeValueMemberBOOL{Value: *v.BOOL}
	case v.NULL != nil:
		return &ddbtypes.AttributeValueMemberNULL{Value: true}
	case v.SS != nil:
		return &ddbtypes.AttributeValueMemberSS{Value: v.SS}
	case v.NS != nil:
		return &ddbtypes.AttributeValueMemberNS{Value: v.NS}
	case v.BS != nil:
		return &ddbtypes.AttributeValueMemberBS{Value: v.BS}
	case v.L != nil:
		ll := make([]ddbtypes.AttributeValue, 0, len(v.L))
		for _, e := range v.L {
			ll = append(ll, toSDKAttr(e))
		}
		return &ddbtypes.AttributeValueMemberL{Value: ll}
	case v.M != nil:
		mm := make(map[string]ddbtypes.AttributeValue, len(v.M))
		for k, e := range v.M {
			mm[k] = toSDKAttr(e)
		}
		return &ddbtypes.AttributeValueMemberM{Value: mm}
	}
	return &ddbtypes.AttributeValueMemberNULL{Value: true}
}

func toSeamItem(it map[string]ddbtypes.AttributeValue) Item {
	if it == nil {
		return nil
	}
	out := make(Item, len(it))
	for n, v := range it {
		out[n] = toSeamAttr(v)
	}
	return out
}

func toSeamAttr(v ddbtypes.AttributeValue) AttrValue {
	switch t := v.(type) {
	case *ddbtypes.AttributeValueMemberS:
		s := t.Value
		return AttrValue{S: &s}
	case *ddbtypes.AttributeValueMemberN:
		n := t.Value
		return AttrValue{N: &n}
	case *ddbtypes.AttributeValueMemberB:
		return AttrValue{B: t.Value}
	case *ddbtypes.AttributeValueMemberBOOL:
		b := t.Value
		return AttrValue{BOOL: &b}
	case *ddbtypes.AttributeValueMemberNULL:
		yes := true
		return AttrValue{NULL: &yes}
	case *ddbtypes.AttributeValueMemberSS:
		return AttrValue{SS: t.Value}
	case *ddbtypes.AttributeValueMemberNS:
		return AttrValue{NS: t.Value}
	case *ddbtypes.AttributeValueMemberBS:
		return AttrValue{BS: t.Value}
	case *ddbtypes.AttributeValueMemberL:
		ll := make([]AttrValue, 0, len(t.Value))
		for _, e := range t.Value {
			ll = append(ll, toSeamAttr(e))
		}
		return AttrValue{L: ll}
	case *ddbtypes.AttributeValueMemberM:
		mm := make(map[string]AttrValue, len(t.Value))
		for k, e := range t.Value {
			mm[k] = toSeamAttr(e)
		}
		return AttrValue{M: mm}
	}
	yes := true
	return AttrValue{NULL: &yes}
}

func toSeamCapacity(cc *ddbtypes.ConsumedCapacity) *ConsumedCapacity {
	if cc == nil {
		return nil
	}
	out := ConsumedCapacity{}
	if cc.TableName != nil {
		out.TableName = *cc.TableName
	}
	if cc.CapacityUnits != nil {
		out.CapacityUnits = *cc.CapacityUnits
	}
	if cc.ReadCapacityUnits != nil {
		out.ReadCapacityUnits = *cc.ReadCapacityUnits
	}
	if cc.WriteCapacityUnits != nil {
		out.WriteCapacityUnits = *cc.WriteCapacityUnits
	}
	return &out
}

func toSeamTable(td *ddbtypes.TableDescription) TableDescription {
	out := TableDescription{
		TableStatus: string(td.TableStatus),
	}
	if td.TableName != nil {
		out.TableName = *td.TableName
	}
	if td.ItemCount != nil {
		out.ItemCount = *td.ItemCount
	}
	if td.TableSizeBytes != nil {
		out.TableSizeBytes = *td.TableSizeBytes
	}
	for _, a := range td.AttributeDefinitions {
		if a.AttributeName == nil {
			continue
		}
		out.AttributeDefinitions = append(out.AttributeDefinitions, AttributeDefinition{
			AttributeName: *a.AttributeName,
			AttributeType: string(a.AttributeType),
		})
	}
	for _, k := range td.KeySchema {
		if k.AttributeName == nil {
			continue
		}
		out.KeySchema = append(out.KeySchema, KeySchemaElement{
			AttributeName: *k.AttributeName,
			KeyType:       string(k.KeyType),
		})
	}
	for _, gsi := range td.GlobalSecondaryIndexes {
		d := GSIDescription{IndexStatus: string(gsi.IndexStatus)}
		if gsi.IndexName != nil {
			d.IndexName = *gsi.IndexName
		}
		for _, k := range gsi.KeySchema {
			if k.AttributeName != nil {
				d.KeySchema = append(d.KeySchema, KeySchemaElement{AttributeName: *k.AttributeName, KeyType: string(k.KeyType)})
			}
		}
		if gsi.Projection != nil {
			d.Projection.ProjectionType = string(gsi.Projection.ProjectionType)
			d.Projection.NonKeyAttributes = gsi.Projection.NonKeyAttributes
		}
		if gsi.ProvisionedThroughput != nil {
			pt := &ProvisionedThroughputDescription{}
			if gsi.ProvisionedThroughput.ReadCapacityUnits != nil {
				pt.ReadCapacityUnits = *gsi.ProvisionedThroughput.ReadCapacityUnits
			}
			if gsi.ProvisionedThroughput.WriteCapacityUnits != nil {
				pt.WriteCapacityUnits = *gsi.ProvisionedThroughput.WriteCapacityUnits
			}
			d.ProvisionedThroughput = pt
		}
		out.GlobalSecondaryIndexes = append(out.GlobalSecondaryIndexes, d)
	}
	for _, lsi := range td.LocalSecondaryIndexes {
		d := LSIDescription{}
		if lsi.IndexName != nil {
			d.IndexName = *lsi.IndexName
		}
		for _, k := range lsi.KeySchema {
			if k.AttributeName != nil {
				d.KeySchema = append(d.KeySchema, KeySchemaElement{AttributeName: *k.AttributeName, KeyType: string(k.KeyType)})
			}
		}
		if lsi.Projection != nil {
			d.Projection.ProjectionType = string(lsi.Projection.ProjectionType)
			d.Projection.NonKeyAttributes = lsi.Projection.NonKeyAttributes
		}
		out.LocalSecondaryIndexes = append(out.LocalSecondaryIndexes, d)
	}
	if td.BillingModeSummary != nil {
		out.BillingModeSummary = &BillingModeSummary{BillingMode: string(td.BillingModeSummary.BillingMode)}
	}
	if td.ProvisionedThroughput != nil {
		pt := &ProvisionedThroughputDescription{}
		if td.ProvisionedThroughput.ReadCapacityUnits != nil {
			pt.ReadCapacityUnits = *td.ProvisionedThroughput.ReadCapacityUnits
		}
		if td.ProvisionedThroughput.WriteCapacityUnits != nil {
			pt.WriteCapacityUnits = *td.ProvisionedThroughput.WriteCapacityUnits
		}
		out.ProvisionedThroughput = pt
	}
	return out
}

func classifyAWS(err error) error {
	var ape smithy.APIError
	if errors.As(err, &ape) {
		ra := time.Duration(0)
		return &awsErrorShim{api: ape, retry: ra, cause: err}
	}
	return err
}

// The cause stays reachable via Unwrap for logs; errmap keeps raw text off Message.
type awsErrorShim struct {
	api   smithy.APIError
	retry time.Duration
	cause error
}

func (s *awsErrorShim) Error() string     { return s.api.ErrorCode() + ": " + s.api.ErrorMessage() }
func (s *awsErrorShim) ErrorCode() string { return s.api.ErrorCode() }
func (s *awsErrorShim) RetryAfter() time.Duration {
	// errmap applies the 1s floor.
	return s.retry
}
func (s *awsErrorShim) Unwrap() error { return s.cause }

var _ = strconv.Itoa
