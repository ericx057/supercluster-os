package base

import "testing"

func TestFillSecretParams(t *testing.T) {
	opts := map[string]string{"auth": "bearer", "auth_password": "inline"}
	got := FillSecretParams(opts, map[string]string{"auth_token": "resolved", "auth_password": "resolved"})
	if got["auth_token"] != "resolved" {
		t.Errorf("empty key not filled: auth_token = %q", got["auth_token"])
	}
	if got["auth_password"] != "inline" {
		t.Errorf("a value the source set was overridden: auth_password = %q", got["auth_password"])
	}
	if _, ok := opts["auth_token"]; ok {
		t.Error("opts was mutated")
	}
	if FillSecretParams(nil, nil) != nil {
		t.Error("no secrets should hand opts back unchanged")
	}
}
