//go:build integration

package mongodb

import "testing"

func TestNewRealDriver_ReturnsNonNilDriver(t *testing.T) {
	t.Parallel()
	d := NewRealDriver()
	if d == nil {
		t.Fatal("NewRealDriver returned nil")
	}
	var _ Driver = d
}
