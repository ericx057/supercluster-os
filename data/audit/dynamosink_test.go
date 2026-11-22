package audit

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type fakeDynamo struct {
	inputs []*dynamodb.PutItemInput
	err    error
}

func (f *fakeDynamo) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	f.inputs = append(f.inputs, in)
	if f.err != nil {
		return nil, f.err
	}
	return &dynamodb.PutItemOutput{}, nil
}

func testKey(b byte) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32)) }

func skOf(t *testing.T, in *dynamodb.PutItemInput) string {
	t.Helper()
	n, ok := in.Item[sortKeyAttr].(*types.AttributeValueMemberN)
	if !ok {
		t.Fatalf("sk is not a number attribute: %#v", in.Item[sortKeyAttr])
	}
	return n.Value
}

func TestDynamoSink_TransientFailureKeepsSequenceDense(t *testing.T) {
	f := &fakeDynamo{}
	s, err := NewDynamoSink(f, "audit-table", "data-gateway#host#boot1")
	if err != nil {
		t.Fatalf("NewDynamoSink: %v", err)
	}
	env := Envelope{Topic: "data.read", Tenant: "acme", Timestamp: time.Unix(1, 0).UTC()}
	if err := s.Append(context.Background(), env); err != nil {
		t.Fatalf("first append: %v", err)
	}
	f.err = errors.New("ProvisionedThroughputExceededException: slow down")
	if err := s.Append(context.Background(), env); err == nil {
		t.Fatal("a transient put failure must surface")
	}
	f.err = nil
	if err := s.Append(context.Background(), env); err != nil {
		t.Fatalf("append after transient failure: %v", err)
	}
	if len(f.inputs) != 3 {
		t.Fatalf("want 3 attempts, got %d", len(f.inputs))
	}
	if got := skOf(t, f.inputs[1]); got != "1" {
		t.Fatalf("failed attempt used sk %q, want 1", got)
	}
	if got := skOf(t, f.inputs[2]); got != "1" {
		t.Fatalf("retry after a transient failure used sk %q, want it to reuse 1 (dense sequence)", got)
	}
}

func TestDynamoSink_AppendIsConditionalAndSequential(t *testing.T) {
	f := &fakeDynamo{}
	s, err := NewDynamoSink(f, "audit-table", "data-gateway#host#boot1")
	if err != nil {
		t.Fatalf("NewDynamoSink: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := s.Append(context.Background(), Envelope{Topic: "data.read", Tenant: "acme", Timestamp: time.Unix(int64(i), 0).UTC()}); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if len(f.inputs) != 2 {
		t.Fatalf("want 2 puts, got %d", len(f.inputs))
	}
	in := f.inputs[0]
	if in.TableName == nil || *in.TableName != "audit-table" {
		t.Fatalf("table: %v", in.TableName)
	}
	if in.ConditionExpression == nil || !strings.Contains(*in.ConditionExpression, "attribute_not_exists") {
		t.Fatalf("append must be conditional, got %v", in.ConditionExpression)
	}
	pk, ok := in.Item["pk"].(*types.AttributeValueMemberS)
	if !ok || pk.Value != "data-gateway#host#boot1" {
		t.Fatalf("pk: %+v", in.Item["pk"])
	}
	for i, want := range []string{"0", "1"} {
		sk, ok := f.inputs[i].Item[sortKeyAttr].(*types.AttributeValueMemberN)
		if !ok || sk.Value != want {
			t.Fatalf("sk[%d]: %+v want %s", i, f.inputs[i].Item[sortKeyAttr], want)
		}
	}
	blob, ok := in.Item["envelope"].(*types.AttributeValueMemberB)
	if !ok || len(blob.Value) == 0 {
		t.Fatalf("envelope blob: %+v", in.Item["envelope"])
	}
	var env Envelope
	if err := json.Unmarshal(blob.Value, &env); err != nil || env.Topic != "data.read" {
		t.Fatalf("envelope roundtrip: %v %+v", err, env)
	}
}

func TestDynamoSink_ConditionalFailureSurfaced(t *testing.T) {
	f := &fakeDynamo{err: &types.ConditionalCheckFailedException{}}
	s, err := NewDynamoSink(f, "audit-table", "stream")
	if err != nil {
		t.Fatalf("NewDynamoSink: %v", err)
	}
	if err := s.Append(context.Background(), Envelope{Topic: "t"}); !errors.Is(err, ErrChainPositionOccupied) {
		t.Fatalf("want ErrChainPositionOccupied, got %v", err)
	}
	if err := s.Append(context.Background(), Envelope{Topic: "t"}); !errors.Is(err, ErrChainPositionOccupied) {
		t.Fatalf("second append must also fail loudly, got %v", err)
	}
}

func TestDynamoSink_ConditionalFailureDoesNotWedge(t *testing.T) {
	f := &fakeDynamo{err: &types.ConditionalCheckFailedException{}}
	s, err := NewDynamoSink(f, "audit-table", "stream")
	if err != nil {
		t.Fatalf("NewDynamoSink: %v", err)
	}
	if err := s.Append(context.Background(), Envelope{Topic: "t"}); !errors.Is(err, ErrChainPositionOccupied) {
		t.Fatalf("want ErrChainPositionOccupied, got %v", err)
	}
	f.err = nil
	if err := s.Append(context.Background(), Envelope{Topic: "t"}); err != nil {
		t.Fatalf("sink wedged after a conditional failure: %v", err)
	}
	for i, want := range []string{"0", "1"} {
		sk, ok := f.inputs[i].Item[sortKeyAttr].(*types.AttributeValueMemberN)
		if !ok || sk.Value != want {
			t.Fatalf("sk[%d]: %+v want %s", i, f.inputs[i].Item[sortKeyAttr], want)
		}
	}
}

func TestNewDynamoSink_Validation(t *testing.T) {
	if _, err := NewDynamoSink(nil, "t", "s"); err == nil {
		t.Fatal("nil client accepted")
	}
	if _, err := NewDynamoSink(&fakeDynamo{}, "", "s"); err == nil {
		t.Fatal("empty table accepted")
	}
	if _, err := NewDynamoSink(&fakeDynamo{}, "t", ""); err == nil {
		t.Fatal("empty stream accepted")
	}
}

func TestBuildSink_CloudTierBuildsOnlyWithTableAndRegion(t *testing.T) {
	base := SinkConfig{
		Backend: "cloud",
		SealKey: testKey(1),
		MEK:     testKey(2),
		Service: "test-binary",
	}

	c := base
	c.DynamoRegion = "us-east-1"
	if _, err := BuildSink(c); err == nil || !strings.Contains(err.Error(), "AUDIT_DYNAMO_TABLE") {
		t.Fatalf("missing table must refuse naming AUDIT_DYNAMO_TABLE, got %v", err)
	}
	c = base
	c.DynamoTable = "audit"
	if _, err := BuildSink(c); err == nil || !strings.Contains(err.Error(), "AUDIT_DYNAMO_REGION") {
		t.Fatalf("missing region must refuse naming AUDIT_DYNAMO_REGION, got %v", err)
	}

	c = base
	c.DynamoTable = "audit"
	c.DynamoRegion = "us-east-1"
	c.DynamoEndpoint = "http://localhost:1"
	c.Prod = true
	sink, err := BuildSink(c)
	if err != nil {
		t.Fatalf("fully configured cloud tier must build (prod accepted): %v", err)
	}
	if sink == nil {
		t.Fatal("nil sink")
	}
}
