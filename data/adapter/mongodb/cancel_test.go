package mongodb

import (
	"context"
	"sync/atomic"
	"testing"
)

func TestMongoKillFunc_FiresKillOpOnSideConnection(t *testing.T) {
	t.Parallel()
	called := atomic.Int32{}
	var capturedConnID string
	db := &recordingKillDB{
		onRunCommand: func(_ context.Context, cmd map[string]any) ([]byte, error) {
			called.Add(1)
			if id, ok := cmd["killOp"].(string); ok {
				capturedConnID = id
			}
			return nil, nil
		},
	}
	kill := NewMongoKillFunc(db)
	kill(context.Background(), "mongo-conn-7")
	if called.Load() != 1 {
		t.Errorf("kill func invoked %d times, want 1", called.Load())
	}
	if capturedConnID != "mongo-conn-7" {
		t.Errorf("killOp payload = %q, want \"mongo-conn-7\"", capturedConnID)
	}
}

func TestMongoKillFunc_NilDatabase_NoCrash(t *testing.T) {
	t.Parallel()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("nil DB caused panic: %v", r)
		}
	}()
	kill := NewMongoKillFunc(nil)
	kill(context.Background(), "any")
}

type recordingKillDB struct {
	onRunCommand func(context.Context, map[string]any) ([]byte, error)
}

func (r *recordingKillDB) Collection(_ string) Collection { return nil }
func (r *recordingKillDB) ListCollectionNames(_ context.Context) ([]string, error) {
	return nil, nil
}
func (r *recordingKillDB) RunCommand(ctx context.Context, cmd map[string]any) ([]byte, error) {
	if r.onRunCommand == nil {
		return nil, nil
	}
	return r.onRunCommand(ctx, cmd)
}
