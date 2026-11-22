//go:build integration

package mysql

import (
	"context"
	"testing"
	"time"
)

func TestMySQLDriver_BuildTagCompiles(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	cfg := MyConfig{
		Host:             "192.0.2.1",
		Port:             3306,
		User:             "u",
		Database:         "d",
		PoolSize:         1,
		StatementTimeout: time.Second,
	}
	drv, err := NewMySQLDriver(ctx, cfg)
	if err == nil {
		_ = drv
		t.Fatal("NewMySQLDriver against TEST-NET-1: expected error, got nil")
	}
}
