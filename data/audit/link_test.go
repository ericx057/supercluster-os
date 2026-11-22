package audit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func linkSigner() *HMACEnvelopeSigner {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 3)
	}
	return NewHMACEnvelopeSigner(key)
}

func signed(t *testing.T, s *HMACEnvelopeSigner, tenant string, i int) Envelope {
	t.Helper()
	env := Envelope{Topic: TopicDataResult, Tenant: tenant, Payload: []byte(fmt.Sprintf("p%d", i)), Timestamp: time.Unix(0, int64(i+1)).UTC()}
	mac, err := s.Sign(env)
	if err != nil {
		t.Fatal(err)
	}
	env.MAC = mac
	return env
}

func writeLinked(t *testing.T, path string, tenants []string, n int) *HMACEnvelopeSigner {
	t.Helper()
	s := linkSigner()
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	ls := NewLinkedSink(fs, s, "gw#host#boot1")
	for i := 0; i < n; i++ {
		for _, tn := range tenants {
			if err := ls.Append(context.Background(), signed(t, s, tn, i)); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
	}
	return s
}

func rewrite(t *testing.T, path string, envs []Envelope) {
	t.Helper()
	out := path + ".tampered"
	fs, err := NewFileSink(out)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	for _, e := range envs {
		if err := fs.Append(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}
}

func kinds(r ChainReport) map[string]int {
	m := map[string]int{}
	for _, p := range r.Problems {
		m[p.Kind]++
	}
	return m
}

func TestLinkedSink_AppendNVerifies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := writeLinked(t, path, []string{"acme"}, 5)
	r, err := VerifyFile(path, s)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK() || r.Records != 5 || r.Unlinked != 0 || len(r.Chains) != 1 || r.Chains[0].HeadSeq != 4 {
		t.Fatalf("report = %+v", r)
	}
}

func TestVerifyFile_DeletedMiddleRecordIsAGap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := writeLinked(t, path, []string{"acme"}, 5)
	envs, _ := ReadAll(path)
	rewrite(t, path, append(append([]Envelope{}, envs[:2]...), envs[3:]...))
	r, _ := VerifyFile(path+".tampered", s)
	if r.OK() || kinds(r)["gap"] != 1 {
		t.Fatalf("deletion not reported as a gap: %+v", r)
	}
}

func TestVerifyFile_EditedRecordFailsMAC(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := writeLinked(t, path, []string{"acme"}, 3)
	envs, _ := ReadAll(path)
	envs[1].Payload = []byte("forged")
	rewrite(t, path, envs)
	r, _ := VerifyFile(path+".tampered", s)
	if r.OK() || kinds(r)["mac"] != 1 || len(r.Problems) != 1 {
		t.Fatalf("edit not reported as one MAC failure: %+v", r)
	}
}

func TestVerifyFile_ReorderIsDetected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := writeLinked(t, path, []string{"acme"}, 4)
	envs, _ := ReadAll(path)
	envs[1], envs[2] = envs[2], envs[1]
	rewrite(t, path, envs)
	r, _ := VerifyFile(path+".tampered", s)
	if r.OK() || kinds(r)["reorder"] == 0 {
		t.Fatalf("reorder not detected: %+v", r)
	}
}

func TestVerifyFile_TenantsAreIndependentChains(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := writeLinked(t, path, []string{"acme", "globex"}, 3)
	envs, _ := ReadAll(path)
	if envs[0].Seq != 0 || envs[1].Seq != 0 || envs[2].Seq != 1 || envs[1].Tenant != "globex" {
		t.Fatalf("tenants share a sequence: %+v", envs[:3])
	}
	r, _ := VerifyFile(path, s)
	if !r.OK() || len(r.Chains) != 2 {
		t.Fatalf("report = %+v", r)
	}
	rewrite(t, path, append(append([]Envelope{}, envs[:2]...), envs[3:]...))
	r, _ = VerifyFile(path+".tampered", s)
	if len(r.Problems) != 1 || r.Problems[0].Tenant != "acme" {
		t.Fatalf("problem not isolated to acme: %+v", r)
	}
}

func TestLinkedSink_ConcurrentAppendsStayContiguous(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := linkSigner()
	fs, err := NewFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	ls := NewLinkedSink(fs, s, "w")
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if err := ls.Append(context.Background(), signed(t, s, fmt.Sprintf("t%d", g%3), g*100+i)); err != nil {
					t.Error(err)
				}
			}
		}(g)
	}
	wg.Wait()
	_ = fs.Close()
	r, err := VerifyFile(path, s)
	if err != nil || !r.OK() || r.Records != 320 || len(r.Chains) != 3 {
		t.Fatalf("report = %+v err=%v", r, err)
	}
}

func TestVerifyFile_UnlinkedRecordsStillVerify(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := linkSigner()
	fs, _ := NewFileSink(path)
	_ = fs.Append(context.Background(), signed(t, s, "acme", 0))
	_ = fs.Close()
	r, _ := VerifyFile(path, s)
	if !r.OK() || r.Unlinked != 1 {
		t.Fatalf("legacy record: %+v", r)
	}
	envs, _ := ReadAll(path)
	envs[0].Payload = []byte("forged")
	rewrite(t, path, envs)
	if r, _ := VerifyFile(path+".tampered", s); kinds(r)["mac"] != 1 {
		t.Fatalf("legacy edit not caught: %+v", r)
	}
}

type flakySink struct {
	failNext error
	got      []Envelope
}

func (f *flakySink) Append(_ context.Context, env Envelope) error {
	if err := f.failNext; err != nil {
		f.failNext = nil
		return err
	}
	f.got = append(f.got, env)
	return nil
}

func TestLinkedSink_RefusesUnsignedAndSurfacesInnerFailures(t *testing.T) {
	s := linkSigner()
	inner := &flakySink{}
	ls := NewLinkedSink(inner, s, "w")
	ctx := context.Background()

	if err := ls.Append(ctx, Envelope{Topic: TopicDataResult, Tenant: "acme"}); err == nil {
		t.Fatal("unsigned envelope was linked and re-signed")
	}
	inner.failNext = errors.New("disk full")
	if err := ls.Append(ctx, signed(t, s, "acme", 0)); err == nil {
		t.Fatal("inner failure was swallowed")
	}
	_ = ls.Append(ctx, signed(t, s, "acme", 1))
	inner.failNext = fmt.Errorf("x: %w", ErrChainPositionOccupied)
	if err := ls.Append(ctx, signed(t, s, "acme", 2)); err == nil {
		t.Fatal("occupied error was swallowed")
	}
	_ = ls.Append(ctx, signed(t, s, "acme", 3))

	c := NewChainChecker(s)
	for _, e := range inner.got {
		c.Check(e)
	}
	if r := c.Report(); !r.OK() || r.Chains[0].HeadSeq != 1 {
		t.Fatalf("chain after failures: %+v", r)
	}
}

type lossyTable struct {
	items map[string][]byte
	lose  bool
	retry bool
}

func (d *lossyTable) PutItem(_ context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	sk := in.Item[sortKeyAttr].(*types.AttributeValueMemberN).Value
	if old, ok := d.items[sk]; ok {
		ccf := &types.ConditionalCheckFailedException{}
		if in.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld {
			ccf.Item = map[string]types.AttributeValue{payloadAttr: &types.AttributeValueMemberB{Value: old}}
		}
		return nil, ccf
	}
	d.items[sk] = in.Item[payloadAttr].(*types.AttributeValueMemberB).Value
	if d.retry {
		d.retry = false
		return nil, &types.ConditionalCheckFailedException{Item: map[string]types.AttributeValue{payloadAttr: in.Item[payloadAttr]}}
	}
	if d.lose {
		d.lose = false
		return nil, errors.New("connection reset")
	}
	return &dynamodb.PutItemOutput{}, nil
}

func TestLinkedSink_AmbiguousWriteKeepsChainVerifiable(t *testing.T) {
	s := linkSigner()
	table := &lossyTable{items: map[string][]byte{}, lose: true}
	ds, err := NewDynamoSink(table, "audit", "stream")
	if err != nil {
		t.Fatal(err)
	}
	ls := NewLinkedSink(ds, s, "w")
	ctx := context.Background()
	if err := ls.Append(ctx, signed(t, s, "acme", 0)); err == nil {
		t.Fatal("A's lost response must surface as an error")
	}
	for i := 1; i <= 3; i++ {
		table.retry = i == 3
		if err := ls.Append(ctx, signed(t, s, "acme", i)); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	c := NewChainChecker(s)
	for i := 0; i < len(table.items); i++ {
		var env Envelope
		if err := json.Unmarshal(table.items[strconv.Itoa(i)], &env); err != nil {
			t.Fatal(err)
		}
		c.Check(env)
	}
	if r := c.Report(); !r.OK() || r.Records != 4 || r.Chains[0].HeadSeq != 3 {
		t.Fatalf("every record must persist once as one verifiable chain: %+v", r)
	}
}

func TestBuildSink_FileTierWritesALinkedChain(t *testing.T) {
	sealB64, mekB64, _ := writerKeys()
	path := filepath.Join(t.TempDir(), "audit.log")
	sink, err := BuildSink(SinkConfig{Backend: "file", FilePath: path, SealKey: sealB64, MEK: mekB64, Service: "data-gateway"})
	if err != nil {
		t.Fatal(err)
	}
	w, err := BuildWriter(SinkConfig{Backend: "file", FilePath: path, SealKey: sealB64, MEK: mekB64, Service: "data-gateway"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := sink.Append(context.Background(), Envelope{Topic: TopicAgentEffect, Tenant: "acme", Payload: []byte("x"), Timestamp: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteDenied(context.Background(), DataDeniedEvent{TenantID: "acme", Timestamp: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	key, _ := decodeKey(sealB64, "k")
	r, err := VerifyFile(path, NewHMACEnvelopeSigner(key))
	if err != nil || !r.OK() || r.Unlinked != 0 || len(r.Chains) != 2 {
		t.Fatalf("report = %+v err=%v", r, err)
	}
}

func TestVerifyFile_UnlinkedAfterLinkedIsFlagged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	s := writeLinked(t, path, []string{"acme"}, 2)
	envs, _ := ReadAll(path)
	envs = append(envs, signed(t, s, "acme", 9))
	rewrite(t, path, envs)
	r, _ := VerifyFile(path+".tampered", s)
	if r.OK() || kinds(r)["unlinked"] != 1 {
		t.Fatalf("replayed unlinked record not flagged: %+v", r)
	}
	other := filepath.Join(t.TempDir(), "b.log")
	rewrite(t, other, append(envs[:2:2], signed(t, s, "beta", 9)))
	if r, _ := VerifyFile(other+".tampered", s); !r.OK() {
		t.Fatalf("another tenant's legacy record is not a splice: %+v", r)
	}
}
