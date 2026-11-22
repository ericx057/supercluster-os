package graphql

import (
	"context"
	"testing"
)

func TestBuildAuthStrategy_AllKinds(t *testing.T) {
	cases := []struct {
		name  string
		extra map[string]string
	}{
		{
			name: "bearer",
			extra: map[string]string{
				"auth":       "bearer",
				"auth_token": "tk",
			},
		},
		{
			name: "basic",
			extra: map[string]string{
				"auth":          "basic",
				"auth_user":     "u",
				"auth_password": "p",
			},
		},
		{
			name: "api_key_header",
			extra: map[string]string{
				"auth":             "api_key_header",
				"auth_header_name": "X-Key",
				"auth_token":       "tk",
			},
		},
		{
			name: "api_key_query",
			extra: map[string]string{
				"auth":            "api_key_query",
				"auth_param_name": "key",
				"auth_token":      "tk",
			},
		},
		{
			name: "oauth_client_credentials",
			extra: map[string]string{
				"auth":               "oauth_client_credentials",
				"auth_token_url":     "https://gql.example.test/oauth/token",
				"auth_client_id":     "cid",
				"auth_client_secret": "secret",
			},
		},
		{
			name: "sigv4",
			extra: map[string]string{
				"auth":            "sigv4",
				"auth_access_key": "AK",
				"auth_secret_key": "SK",
				"auth_region":     "us-east-1",
				"auth_service":    "execute-api",
			},
		},
		{
			name: "custom",
			extra: map[string]string{
				"auth":             "custom",
				"auth_custom_name": "my-signer",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newGraphqlAdapter(t, newFakeDriver())
			conn, err := a.Connect(context.Background(), newConnConfig(tc.extra))
			if err != nil {
				t.Fatalf("Connect: %v", err)
			}
			gc := conn.(*graphqlConnection)
			if gc.auth == nil {
				t.Fatal("auth strategy must be bound")
			}
			_ = a.Close(conn)
		})
	}
}
