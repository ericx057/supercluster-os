package audit

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func dynamoItems(t *testing.T, tenant string, n int) []map[string]types.AttributeValue {
	t.Helper()
	base := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	var out []map[string]types.AttributeValue
	for i := 0; i < n; i++ {
		out = append(out, auditItem(t, "s#1", int64(i),
			testEnv(tenant, "e"+strconv.Itoa(i), base.Add(time.Duration(i)*time.Second))))
	}
	return out
}

func TestDynamoReader_ExactlyAtTheCeilingIsServed(t *testing.T) {
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{{Items: dynamoItems(t, "acme", 5)}}}
	r, _ := NewDynamoReader(fq, "audit", 5)

	out, err := r.Envelopes(context.Background(), "acme")
	if err != nil {
		t.Fatalf("a chain of exactly the ceiling was refused: %v", err)
	}
	if len(out) != 5 {
		t.Fatalf("got %d envelopes, want 5", len(out))
	}
}

func TestDynamoReader_EachEnvelopeIgnoresTheCeiling(t *testing.T) {
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{{Items: dynamoItems(t, "acme", 12)}}}
	r, _ := NewDynamoReader(fq, "audit", 5)

	var ordinals []int
	if err := r.EachEnvelope(context.Background(), "acme", func(ordinal int, _ Envelope) bool {
		ordinals = append(ordinals, ordinal)
		return true
	}); err != nil {
		t.Fatalf("EachEnvelope: %v", err)
	}
	if len(ordinals) != 12 {
		t.Fatalf("streamed %d records, want all 12 — the ceiling must not bound a stream", len(ordinals))
	}
	for i, got := range ordinals {
		if got != i {
			t.Fatalf("ordinal %d at position %d: ordinals must be dense and ascending", got, i)
		}
	}
}

func TestDynamoReader_EachEnvelopeStopsPagingWhenTheCallerStops(t *testing.T) {
	fq := &fakeQuery{pages: []*dynamodb.QueryOutput{
		{Items: dynamoItems(t, "acme", 3), LastEvaluatedKey: map[string]types.AttributeValue{
			partitionKeyAttr: &types.AttributeValueMemberS{Value: "s#1"},
		}},
		{Items: dynamoItems(t, "acme", 3)},
	}}
	r, _ := NewDynamoReader(fq, "audit", 100)

	seen := 0
	if err := r.EachEnvelope(context.Background(), "acme", func(_ int, _ Envelope) bool {
		seen++
		return seen < 2
	}); err != nil {
		t.Fatalf("EachEnvelope: %v", err)
	}
	if seen != 2 {
		t.Fatalf("delivered %d records after the caller stopped at 2", seen)
	}
	if len(fq.inputs) != 1 {
		t.Fatalf("issued %d queries; a caller that stopped inside page 1 must not fetch page 2", len(fq.inputs))
	}
}

func TestDynamoReader_EachEnvelopeRequiresATenant(t *testing.T) {
	r, _ := NewDynamoReader(&fakeQuery{}, "audit", 10)
	err := r.EachEnvelope(context.Background(), "", func(int, Envelope) bool { return true })
	if err == nil {
		t.Fatal("an untenanted stream was allowed; it would read every tenant's chain")
	}
}

func TestDynamoReader_RecordIdentitySurvivesIndexReordering(t *testing.T) {
	items := dynamoItems(t, "acme", 2)
	readIDs := func(records []map[string]types.AttributeValue) []string {
		t.Helper()
		r, _ := NewDynamoReader(&fakeQuery{pages: []*dynamodb.QueryOutput{{Items: records}}}, "audit", 10)
		var ids []string
		if err := r.EachRecord(context.Background(), "acme", func(id string, _ Envelope) bool { ids = append(ids, id); return true }); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	first := readIDs(items[1:])
	second := readIDs(items)
	if len(first) != 1 || len(second) != 2 || first[0] != second[1] || second[0] == second[1] {
		t.Fatalf("unstable identities: %v -> %v", first, second)
	}
	delete(items[0], partitionKeyAttr)
	r, _ := NewDynamoReader(&fakeQuery{pages: []*dynamodb.QueryOutput{{Items: items}}}, "audit", 10)
	if err := r.EachRecord(context.Background(), "acme", func(string, Envelope) bool { return true }); err == nil {
		t.Fatal("missing persistent primary key accepted")
	}
}

func TestEachByTenant_OrdinalsAreTenantScoped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chain.log")
	sink, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	base := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	for i, tenant := range []string{"acme", "other", "acme", "other", "acme"} {
		if err := sink.Append(context.Background(), testEnv(tenant, "e"+strconv.Itoa(i), base.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var topics []string
	var ordinals []int
	if err := EachByTenant(path, "acme", func(ordinal int, env Envelope) bool {
		ordinals = append(ordinals, ordinal)
		topics = append(topics, env.Topic)
		return true
	}); err != nil {
		t.Fatalf("EachByTenant: %v", err)
	}
	if len(ordinals) != 3 {
		t.Fatalf("streamed %d records for acme, want 3", len(ordinals))
	}
	for i, got := range ordinals {
		if got != i {
			t.Fatalf("ordinal %d at position %d: the other tenant's records must not advance acme's ordinals", got, i)
		}
	}
	if topics[0] != "e0" || topics[1] != "e2" || topics[2] != "e4" {
		t.Fatalf("streamed %v, want acme's own records in append order", topics)
	}
}

func TestEachRecord_StopsWhenTheCallerStops(t *testing.T) {
	path := filepath.Join(t.TempDir(), "chain.log")
	sink, err := NewFileSink(path)
	if err != nil {
		t.Fatalf("NewFileSink: %v", err)
	}
	base := time.Date(2026, 8, 12, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		if err := sink.Append(context.Background(), testEnv("acme", "e"+strconv.Itoa(i), base)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	_ = sink.Close()

	seen := 0
	if err := EachRecord(path, func(Envelope) bool {
		seen++
		return seen < 2
	}); err != nil {
		t.Fatalf("EachRecord: %v", err)
	}
	if seen != 2 {
		t.Fatalf("delivered %d records after the caller stopped at 2", seen)
	}
}

func TestEachRecord_MissingFileIsAnError(t *testing.T) {
	err := EachRecord(filepath.Join(t.TempDir(), "absent.log"), func(Envelope) bool { return true })
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err=%v, want a not-exist error — an unreadable chain must not read as an empty one", err)
	}
}
