//go:build integration

package mongodb

import (
	"context"
	"os"
	"testing"
	"time"
)

func liveMongoCollection(t *testing.T, name string) (Client, Collection) {
	t.Helper()
	uri := os.Getenv("MONGO_LIVE_URI")
	if uri == "" {
		t.Skip("MONGO_LIVE_URI not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := NewRealDriver().Open(ctx, MongoConfig{URI: uri})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	db := client.Database("txn_live")
	if _, err := db.RunCommand(ctx, map[string]any{"create": name}); err != nil {
		t.Logf("create %s: %v", name, err)
	}
	coll := db.Collection(name)
	if _, err := coll.DeleteOne(ctx, map[string]any{"_id": "probe"}, WriteOptions{}); err != nil {
		t.Fatalf("reset: %v", err)
	}
	return client, coll
}

func probeExists(t *testing.T, coll Collection) bool {
	t.Helper()
	cur, err := coll.Find(context.Background(), map[string]any{"_id": "probe"}, FindOptions{})
	if err != nil {
		t.Fatalf("find: %v", err)
	}
	defer func() { _ = cur.Close(context.Background()) }()
	return cur.Next(context.Background())
}

func runLiveTxn(t *testing.T, client Client, coll Collection, commit bool) {
	t.Helper()
	ctx := context.Background()
	sess, err := client.StartSession()
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer sess.EndSession(ctx)
	if err := sess.StartTransaction(TransactionOptions{ReadConcern: "snapshot", WriteConcern: "majority"}); err != nil {
		t.Fatalf("start txn: %v", err)
	}
	txCtx := sess.Bind(ctx)
	if _, err := coll.InsertOne(txCtx, map[string]any{"_id": "probe"}, WriteOptions{}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if commit {
		if err := sess.CommitTransaction(txCtx); err != nil {
			t.Fatalf("commit: %v", err)
		}
		return
	}
	if err := sess.AbortTransaction(txCtx); err != nil {
		t.Fatalf("abort: %v", err)
	}
}

func TestLiveMongoBoundWritesAbort(t *testing.T) {
	client, coll := liveMongoCollection(t, "abort_probe")
	runLiveTxn(t, client, coll, false)
	if probeExists(t, coll) {
		t.Fatal("write survived abort: the bound ctx did not join the transaction")
	}
}

func TestLiveMongoBoundWritesCommit(t *testing.T) {
	client, coll := liveMongoCollection(t, "commit_probe")
	runLiveTxn(t, client, coll, true)
	if !probeExists(t, coll) {
		t.Fatal("committed write missing")
	}
}
