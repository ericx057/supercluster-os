package audit

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type fakeQuery struct {
	inputs []*dynamodb.QueryInput
	pages  []*dynamodb.QueryOutput
	err    error
}

func (f *fakeQuery) Query(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	f.inputs = append(f.inputs, in)
	if f.err != nil {
		return nil, f.err
	}
	if len(f.pages) == 0 {
		return &dynamodb.QueryOutput{}, nil
	}
	p := f.pages[0]
	f.pages = f.pages[1:]
	return p, nil
}

func auditItem(t *testing.T, stream string, seq int64, e Envelope) map[string]types.AttributeValue {
	t.Helper()
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return map[string]types.AttributeValue{
		partitionKeyAttr: &types.AttributeValueMemberS{Value: stream},
		sortKeyAttr:      &types.AttributeValueMemberN{Value: strconv.FormatInt(seq, 10)},
		tenantAttr:       &types.AttributeValueMemberS{Value: e.Tenant},
		timestampAttr:    &types.AttributeValueMemberN{Value: strconv.FormatInt(e.Timestamp.UnixNano(), 10)},
		payloadAttr:      &types.AttributeValueMemberB{Value: body},
	}
}

func testEnv(tenant, topic string, at time.Time) Envelope {
	return Envelope{Topic: topic, Tenant: tenant, Timestamp: at.UTC(), Payload: []byte(topic)}
}

func TestDynamoReader_QueriesTheTenantIndexByKey(t *testing.T) {
	fq := &fakeQuery{}
	r, err := NewDynamoReader(fq, "audit", 10)
	if err != nil {
		t.Fatalf("NewDynamoReader: %v", err)
	}
	if _, err := r.Envelopes(context.Background(), "acme"); err != nil {
		t.Fatalf("Envelopes: %v", err)
	}
	if len(fq.inputs) != 1 {
		t.Fatalf("issued %d queries, want 1", len(fq.inputs))
	}
	in := fq.inputs[0]
	if in.IndexName == nil || *in.IndexName != tenantIndex {
		t.Errorf("query index = %v, want %q", in.IndexName, tenantIndex)
	}
	if in.KeyConditionExpression == nil || *in.KeyConditionExpression == "" {
		t.Fatal("the read has no key condition — it is a full scan of the index")
	}
	if in.FilterExpression != nil {
		t.Errorf("the tenant is applied as a FILTER (%q), not as a key — every other tenant's records are read on the way past", *in.FilterExpression)
	}
	got, ok := in.ExpressionAttributeValues[":t"].(*types.AttributeValueMemberS)
	if !ok || got.Value != "acme" {
		t.Errorf("key condition binds %v, want tenant acme", in.ExpressionAttributeValues[":t"])
	}
	if in.ExpressionAttributeNames["#t"] != tenantAttr {
		t.Errorf("key condition names %q, want %q", in.ExpressionAttributeNames["#t"], tenantAttr)
	}
}

func TestDynamoReader_ReturnsTheWholeChainInAppendOrder(t *testing.T) {
	base := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{{Items: []map[string]types.AttributeValue{
		auditItem(t, "s#1", 0, testEnv("acme", "first", base)),
		auditItem(t, "s#1", 1, testEnv("acme", "second", base.Add(time.Minute))),
		auditItem(t, "s#1", 2, testEnv("acme", "third", base.Add(2*time.Minute))),
	}}}}
	r, _ := NewDynamoReader(fq, "audit", 10)

	out, err := r.Envelopes(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Envelopes: %v", err)
	}
	if fwd := fq.inputs[0].ScanIndexForward; fwd == nil || !*fwd {
		t.Error("the index is walked newest-first, so a record's index in the result shifts every time a record is appended")
	}
	var got []string
	for _, e := range out {
		got = append(got, e.Topic)
	}
	if strings.Join(got, ",") != "first,second,third" {
		t.Errorf("envelopes returned %v, want append order oldest-first", got)
	}
}

func TestDynamoReader_FollowsPagination(t *testing.T) {
	base := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	cont := map[string]types.AttributeValue{partitionKeyAttr: &types.AttributeValueMemberS{Value: "s#1"}}
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{
		{Items: []map[string]types.AttributeValue{auditItem(t, "s#1", 0, testEnv("acme", "a", base))}, LastEvaluatedKey: cont},
		{Items: []map[string]types.AttributeValue{auditItem(t, "s#1", 1, testEnv("acme", "b", base.Add(time.Minute)))}},
	}}
	r, _ := NewDynamoReader(fq, "audit", 10)

	out, err := r.Envelopes(context.Background(), "acme")
	if err != nil {
		t.Fatalf("Envelopes: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("returned %d envelopes across two pages, want 2", len(out))
	}
	if len(fq.inputs) != 2 || fq.inputs[1].ExclusiveStartKey == nil {
		t.Fatal("the continuation token was not followed — the read stops at the first short page")
	}
	if out[0].Topic != "a" || out[1].Topic != "b" {
		t.Errorf("pages assembled out of order: %s,%s", out[0].Topic, out[1].Topic)
	}
}

func TestDynamoReader_RefusesRatherThanTruncates(t *testing.T) {
	base := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	var many []map[string]types.AttributeValue
	for i := 0; i < 12; i++ {
		many = append(many, auditItem(t, "s#1", int64(i), testEnv("acme", "e"+strconv.Itoa(i), base.Add(time.Duration(i)*time.Second))))
	}
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{{Items: many}}}
	r, _ := NewDynamoReader(fq, "audit", 5)

	out, err := r.Envelopes(context.Background(), "acme")
	if !errors.Is(err, ErrChainTooLargeToRead) {
		t.Fatalf("a chain past the ceiling returned err=%v — a silently truncated audit chain reads as a complete one", err)
	}
	if len(out) != 0 {
		t.Errorf("a refused read still handed back %d envelopes", len(out))
	}
	if !strings.Contains(err.Error(), "acme") || !strings.Contains(err.Error(), "5") {
		t.Errorf("error %q names neither the tenant nor the ceiling an operator has to raise", err)
	}
}

func TestDynamoReader_ErrorIsNotAnEmptyChain(t *testing.T) {
	fq := &fakeQuery{err: errors.New("throttled")}
	r, _ := NewDynamoReader(fq, "audit", 10)
	out, err := r.Envelopes(context.Background(), "acme")
	if err == nil {
		t.Fatal("a failed read returned no error, so an unreadable chain renders as an empty one")
	}
	if len(out) != 0 {
		t.Errorf("a failed read returned %d envelopes", len(out))
	}
}

func TestDynamoReader_UndecodableRecordNamesItsPosition(t *testing.T) {
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{{Items: []map[string]types.AttributeValue{
		{
			partitionKeyAttr: &types.AttributeValueMemberS{Value: "gw#host#abc"},
			sortKeyAttr:      &types.AttributeValueMemberN{Value: "7"},
			payloadAttr:      &types.AttributeValueMemberB{Value: []byte("{not json")},
		},
	}}}}
	r, _ := NewDynamoReader(fq, "audit", 10)
	_, err := r.Envelopes(context.Background(), "acme")
	if err == nil {
		t.Fatal("a corrupt record decoded without complaint")
	}
	if !strings.Contains(err.Error(), "gw#host#abc#7") {
		t.Errorf("error %q does not name the record's position", err)
	}
}

func TestNewDynamoReader_Validation(t *testing.T) {
	if _, err := NewDynamoReader(nil, "audit", 10); err == nil {
		t.Error("a nil client built a reader that can only ever return nothing")
	}
	if _, err := NewDynamoReader(&fakeQuery{}, "", 10); err == nil {
		t.Error("an empty table built a reader")
	}
	r, err := NewDynamoReader(&fakeQuery{}, "audit", 0)
	if err != nil {
		t.Fatalf("NewDynamoReader: %v", err)
	}
	if r.ceiling != DefaultReadCeiling {
		t.Errorf("unstated ceiling became %d, want the %d default — an unbounded audit read grows with the table forever", r.ceiling, DefaultReadCeiling)
	}
	if _, err := r.Envelopes(context.Background(), ""); err == nil {
		t.Error("an empty tenant was accepted; a cross-tenant audit read must never be one missing argument away")
	}
}
