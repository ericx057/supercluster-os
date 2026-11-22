//go:build integration

package audit

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func startDynamoLocal(t *testing.T) string {
	t.Helper()
	if ep := os.Getenv("DYNAMODB_TEST_ENDPOINT"); ep != "" {
		return ep
	}
	ctx := context.Background()
	ctr, err := tc.GenericContainer(ctx, tc.GenericContainerRequest{
		ContainerRequest: tc.ContainerRequest{
			Image:        "amazon/dynamodb-local:2.5.2",
			ExposedPorts: []string{"8000/tcp"},
			WaitingFor:   wait.ForListeningPort("8000/tcp"),
		},
		Started: true,
	})
	if err != nil {
		t.Skipf("testcontainers failed to start dynamodb-local (Docker may be unavailable): %v", err)
	}
	t.Cleanup(func() {
		if termErr := tc.TerminateContainer(ctr); termErr != nil {
			t.Logf("container terminate: %v", termErr)
		}
	})
	host, err := ctr.Host(ctx)
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	port, err := ctr.MappedPort(ctx, "8000/tcp")
	if err != nil {
		t.Fatalf("container port: %v", err)
	}
	return "http://" + host + ":" + port.Port()
}

func sideClient(t *testing.T, endpoint string) *dynamodb.Client {
	t.Helper()
	awsCfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("local", "local", "")),
	)
	if err != nil {
		t.Fatalf("aws config: %v", err)
	}
	return dynamodb.NewFromConfig(awsCfg, func(o *dynamodb.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

func auditTableName(t *testing.T, prefix string) string {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("table name: %v", err)
	}
	return prefix + "-" + hex.EncodeToString(b)
}

func createAuditTable(ctx context.Context, t *testing.T, cli *dynamodb.Client, table string) {
	t.Helper()
	if _, err := cli.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(table),
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String(partitionKeyAttr), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(sortKeyAttr), AttributeType: types.ScalarAttributeTypeN},
			{AttributeName: aws.String(tenantAttr), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String(timestampAttr), AttributeType: types.ScalarAttributeTypeN},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String(partitionKeyAttr), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String(sortKeyAttr), KeyType: types.KeyTypeRange},
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{{
			IndexName: aws.String(tenantIndex),
			KeySchema: []types.KeySchemaElement{
				{AttributeName: aws.String(tenantAttr), KeyType: types.KeyTypeHash},
				{AttributeName: aws.String(timestampAttr), KeyType: types.KeyTypeRange},
			},
			Projection: &types.Projection{
				ProjectionType:   types.ProjectionTypeInclude,
				NonKeyAttributes: []string{payloadAttr},
			},
		}},
		BillingMode: types.BillingModePayPerRequest,
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}
}

func TestDynamoSinkIntegration_SealedChainAppends(t *testing.T) {
	endpoint := startDynamoLocal(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")

	side := sideClient(t, endpoint)
	table := auditTableName(t, "audit-chain")
	createAuditTable(ctx, t, side, table)

	key := func(b byte) string {
		raw := make([]byte, 32)
		for i := range raw {
			raw[i] = b
		}
		return base64.StdEncoding.EncodeToString(raw)
	}
	sink, err := BuildSink(SinkConfig{
		Backend:        "cloud",
		SealKey:        key(1),
		MEK:            key(2),
		Prod:           true,
		Service:        "audit-itest",
		DynamoTable:    table,
		DynamoRegion:   "us-east-1",
		DynamoEndpoint: endpoint,
	})
	if err != nil {
		t.Fatalf("BuildSink cloud: %v", err)
	}

	for i := 0; i < 3; i++ {
		env := Envelope{
			Topic:     TopicDataIntent,
			Tenant:    "acme",
			Payload:   []byte(`{"n":` + string(rune('0'+i)) + `}`),
			Timestamp: time.Now().UTC(),
		}
		if err := sink.Append(ctx, env); err != nil {
			t.Fatalf("sealed append %d: %v", i, err)
		}
	}

	out, err := side.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String(table)})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if out.Count != 3 {
		t.Fatalf("want 3 items, got %d", out.Count)
	}
	seen := map[string]bool{}
	for _, item := range out.Items {
		sk := item[sortKeyAttr].(*types.AttributeValueMemberN).Value
		if seen[sk] {
			t.Fatalf("duplicate chain position %s", sk)
		}
		seen[sk] = true
		blob := item["envelope"].(*types.AttributeValueMemberB).Value
		if len(blob) == 0 {
			t.Fatal("empty envelope blob")
		}
		if containsSubslice(blob, []byte(`{"n":`)) {
			t.Fatal("payload stored in plaintext — sealing chain not applied")
		}
	}
	for _, want := range []string{"0", "1", "2"} {
		if !seen[want] {
			t.Fatalf("missing chain position %s (got %v)", want, seen)
		}
	}

	raw, err := newDynamoClient(ctx, "us-east-1", endpoint)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	stream := out.Items[0]["pk"].(*types.AttributeValueMemberS).Value
	second, err := NewDynamoSink(raw, table, stream)
	if err != nil {
		t.Fatalf("second sink: %v", err)
	}
	if err := second.Append(ctx, Envelope{Topic: TopicDataIntent, Tenant: "acme"}); !errors.Is(err, ErrChainPositionOccupied) {
		t.Fatalf("second writer must be refused with ErrChainPositionOccupied, got %v", err)
	}
}

func TestDynamoIntegration_TenantReadRoundTrip(t *testing.T) {
	endpoint := startDynamoLocal(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	t.Setenv("AWS_ACCESS_KEY_ID", "local")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "local")

	side := sideClient(t, endpoint)
	table := auditTableName(t, "audit-roundtrip")
	createAuditTable(ctx, t, side, table)

	mek := make([]byte, 32)
	seal := make([]byte, 32)
	for i := range mek {
		mek[i] = byte(i + 3)
		seal[i] = byte(i + 100)
	}
	b64 := base64.StdEncoding.EncodeToString
	sink, err := BuildSink(SinkConfig{
		Backend:        "cloud",
		SealKey:        b64(seal),
		MEK:            b64(mek),
		Prod:           true,
		Service:        "audit-roundtrip",
		DynamoTable:    table,
		DynamoRegion:   "us-east-1",
		DynamoEndpoint: endpoint,
	})
	if err != nil {
		t.Fatalf("BuildSink cloud: %v", err)
	}

	base := time.Now().UTC().Add(-time.Hour)
	want := []string{"first", "second", "third"}
	for i, body := range want {
		if err := sink.Append(ctx, Envelope{
			Topic: TopicDataIntent, Tenant: "acme",
			Payload: []byte(body), Timestamp: base.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatalf("append acme %d: %v", i, err)
		}
		if err := sink.Append(ctx, Envelope{
			Topic: TopicDataIntent, Tenant: "globex",
			Payload: []byte("globex-" + body), Timestamp: base.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatalf("append globex %d: %v", i, err)
		}
	}

	rd, err := NewDynamoTenantReader(ctx, table, "us-east-1", endpoint, 100)
	if err != nil {
		t.Fatalf("NewDynamoTenantReader: %v", err)
	}
	var envs []Envelope
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		envs, err = rd.Envelopes(ctx, "acme")
		if err != nil {
			t.Fatalf("Envelopes: %v", err)
		}
		if len(envs) == len(want) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if len(envs) != len(want) {
		t.Fatalf("read %d of %d records for acme — the tenant index is not returning the chain", len(envs), len(want))
	}

	enc, err := NewCipherEncryptor(NewStaticMasterKey(mek))
	if err != nil {
		t.Fatalf("encryptor: %v", err)
	}
	for i, env := range envs {
		if env.Tenant != "acme" {
			t.Fatalf("record %d belongs to tenant %q — the read is not scoped by the index key", i, env.Tenant)
		}
		plain, derr := enc.DecryptEvent(ctx, env.Tenant, env.Payload, env.WrappedDEK)
		if derr != nil {
			t.Fatalf("record %d did not decrypt: %v", i, derr)
		}
		if string(plain) != want[i] {
			t.Fatalf("record %d = %q, want %q — append order is not preserved, so a record's index is not a stable identity",
				i, plain, want[i])
		}
	}

	other, err := rd.Envelopes(ctx, "globex")
	if err != nil {
		t.Fatalf("Envelopes globex: %v", err)
	}
	if len(other) != len(want) {
		t.Fatalf("globex read %d of %d records", len(other), len(want))
	}

	tight, err := NewDynamoTenantReader(ctx, table, "us-east-1", endpoint, 2)
	if err != nil {
		t.Fatalf("NewDynamoTenantReader: %v", err)
	}
	if _, err := tight.Envelopes(ctx, "acme"); !errors.Is(err, ErrChainTooLargeToRead) {
		t.Fatalf("a chain past the ceiling returned %v, want ErrChainTooLargeToRead", err)
	}
}

func containsSubslice(haystack, needle []byte) bool {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := range needle {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
