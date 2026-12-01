//go:build integration

package mongodb

import (
	"context"
	"testing"

	mongodrv "go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestRealSessionBindAttachesDriverSession(t *testing.T) {
	ctx := context.Background()
	client, err := mongodrv.Connect(ctx, options.Client().ApplyURI("mongodb://127.0.0.1:1"))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = client.Disconnect(ctx) }()
	sess, err := client.StartSession()
	if err != nil {
		t.Fatalf("start session: %v", err)
	}
	defer sess.EndSession(ctx)

	bound := (&realSession{s: sess}).Bind(ctx)
	if mongodrv.SessionFromContext(bound) != sess {
		t.Fatal("Bind must attach the driver session so collection ops join the transaction")
	}
}
