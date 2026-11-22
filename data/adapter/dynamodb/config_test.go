package dynamodb_test

import (
	"errors"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	dyn "github.com/ericx057/supercluster-dataplane/data/adapter/dynamodb"
)

func assertInvalid(t *testing.T, err error, wantToken string) {
	t.Helper()
	if err == nil {
		t.Fatalf("want error %q, got nil", wantToken)
	}
	var ce *core.Error
	if !errors.As(err, &ce) {
		t.Fatalf("want *core.Error, got %T (%v)", err, err)
	}
	if ce.Code != core.INVALID_QUERY {
		t.Errorf("Code = %v, want INVALID_QUERY", ce.Code)
	}
	if ce.Message != wantToken {
		t.Errorf("Message = %q, want %q", ce.Message, wantToken)
	}
}

func TestDynamoDB_ParseConfig_RegionRequired(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"tables": "users",
		},
	})
	assertInvalid(t, err, "dynamodb_config_region_required")
}

func TestDynamoDB_ParseConfig_AuthModeDefaultsIAM(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.AuthMode != dyn.AuthIAM {
		t.Errorf("AuthMode default = %v, want %v", cfg.AuthMode, dyn.AuthIAM)
	}
}

func TestDynamoDB_ParseConfig_AuthModeUnknown(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "users",
			"auth_mode": "bogus",
		},
	})
	assertInvalid(t, err, "dynamodb_config_auth_mode_unknown")
}

func TestDynamoDB_ParseConfig_StaticRequiresSecretRef(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "users",
			"auth_mode": "static",
		},
	})
	assertInvalid(t, err, "dynamodb_config_static_requires_secret_ref")
}

func TestDynamoDB_ParseConfig_StaticAuthValid(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		SecretRef: "vault://kv/data/aws",
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "users",
			"auth_mode": "static",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.AuthMode != dyn.AuthStatic {
		t.Errorf("AuthMode = %v, want %v", cfg.AuthMode, dyn.AuthStatic)
	}
	if cfg.SecretRef != "vault://kv/data/aws" {
		t.Errorf("SecretRef = %q, want vault://kv/data/aws", cfg.SecretRef)
	}
}

func TestDynamoDB_ParseConfig_AssumeRoleRequiresRoleARN(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "users",
			"auth_mode": "assume_role",
		},
	})
	assertInvalid(t, err, "dynamodb_config_assume_role_requires_role_arn")
}

func TestDynamoDB_ParseConfig_AssumeRoleWithOptionals(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":       "us-east-1",
			"tables":       "users",
			"auth_mode":    "assume_role",
			"role_arn":     "arn:aws:iam::123456789012:role/data-reader",
			"external_id":  "ext-123",
			"session_name": "sc-session",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.AuthMode != dyn.AuthAssumeRole {
		t.Errorf("AuthMode = %v, want %v", cfg.AuthMode, dyn.AuthAssumeRole)
	}
	if cfg.RoleARN != "arn:aws:iam::123456789012:role/data-reader" {
		t.Errorf("RoleARN = %q, unexpected", cfg.RoleARN)
	}
	if cfg.ExternalID != "ext-123" {
		t.Errorf("ExternalID = %q, want ext-123", cfg.ExternalID)
	}
	if cfg.SessionName != "sc-session" {
		t.Errorf("SessionName = %q, want sc-session", cfg.SessionName)
	}
}

func TestDynamoDB_ParseConfig_AssumeRoleMinimalValid(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "users",
			"auth_mode": "assume_role",
			"role_arn":  "arn:aws:iam::123456789012:role/data-reader",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.ExternalID != "" || cfg.SessionName != "" {
		t.Errorf("optionals leaked: %+v", cfg)
	}
}

func TestDynamoDB_ParseConfig_AllowScanDefaultFalse(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.AllowScan {
		t.Error("AllowScan default = true, want false")
	}
}

func TestDynamoDB_ParseConfig_AllowScanTrue(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":     "us-east-1",
			"tables":     "users",
			"allow_scan": "true",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if !cfg.AllowScan {
		t.Error("AllowScan = false, want true when explicitly enabled")
	}
}

func TestDynamoDB_ParseConfig_AllowScanFalse(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":     "us-east-1",
			"tables":     "users",
			"allow_scan": "false",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.AllowScan {
		t.Error("AllowScan = true, want false when explicitly disabled")
	}
}

func TestDynamoDB_ParseConfig_AllowScanInvalidBool(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":     "us-east-1",
			"tables":     "users",
			"allow_scan": "maybe",
		},
	})
	assertInvalid(t, err, "dynamodb_config_allow_scan_invalid_bool")
}

func TestDynamoDB_ParseConfig_CapacityModeDefault(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.CapacityMode != dyn.CapacityPayPerRequest {
		t.Errorf("CapacityMode default = %v, want %v", cfg.CapacityMode, dyn.CapacityPayPerRequest)
	}
}

func TestDynamoDB_ParseConfig_CapacityModeProvisioned(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":                 "us-east-1",
			"tables":                 "users,orders",
			"capacity_mode":          "provisioned",
			"provisioned_rcu_users":  "100",
			"provisioned_wcu_users":  "50",
			"provisioned_rcu_orders": "200",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.CapacityMode != dyn.CapacityProvisioned {
		t.Errorf("CapacityMode = %v, want %v", cfg.CapacityMode, dyn.CapacityProvisioned)
	}
	if got := cfg.ProvisionedRCU["users"]; got != 100 {
		t.Errorf("ProvisionedRCU[users] = %d, want 100", got)
	}
	if got := cfg.ProvisionedWCU["users"]; got != 50 {
		t.Errorf("ProvisionedWCU[users] = %d, want 50", got)
	}
	if got := cfg.ProvisionedRCU["orders"]; got != 200 {
		t.Errorf("ProvisionedRCU[orders] = %d, want 200", got)
	}
	if _, ok := cfg.ProvisionedWCU["orders"]; ok {
		t.Errorf("ProvisionedWCU[orders] unexpectedly present")
	}
}

func TestDynamoDB_ParseConfig_CapacityModeUnknown(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "users",
			"capacity_mode": "burst",
		},
	})
	assertInvalid(t, err, "dynamodb_config_capacity_mode_unknown")
}

func TestDynamoDB_ParseConfig_ProvisionedThroughputInvalid(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":                "us-east-1",
			"tables":                "users",
			"capacity_mode":         "provisioned",
			"provisioned_rcu_users": "not-a-number",
		},
	})
	assertInvalid(t, err, "dynamodb_config_provisioned_throughput_invalid")
}

func TestDynamoDB_ParseConfig_ProvisionedThroughputNegative(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":                "us-east-1",
			"tables":                "users",
			"capacity_mode":         "provisioned",
			"provisioned_wcu_users": "-5",
		},
	})
	assertInvalid(t, err, "dynamodb_config_provisioned_throughput_invalid")
}

func TestDynamoDB_ParseConfig_TablesRequired(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
		},
	})
	assertInvalid(t, err, "dynamodb_config_tables_required")
}

func TestDynamoDB_ParseConfig_TablesEmptyString(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "",
		},
	})
	assertInvalid(t, err, "dynamodb_config_tables_required")
}

func TestDynamoDB_ParseConfig_TablesEmptyEntry(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users,,orders",
		},
	})
	assertInvalid(t, err, "dynamodb_config_tables_empty_entry")
}

func TestDynamoDB_ParseConfig_TablesTrimsWhitespace(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": " users , orders ,  invoices",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	want := []string{"users", "orders", "invoices"}
	if len(cfg.Tables) != len(want) {
		t.Fatalf("Tables len = %d, want %d (%v)", len(cfg.Tables), len(want), cfg.Tables)
	}
	for i, w := range want {
		if cfg.Tables[i] != w {
			t.Errorf("Tables[%d] = %q, want %q", i, cfg.Tables[i], w)
		}
	}
}

func TestDynamoDB_ParseConfig_MaxInFlightDefault(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.MaxInFlight != 1000 {
		t.Errorf("MaxInFlight default = %d, want 1000", cfg.MaxInFlight)
	}
}

func TestDynamoDB_ParseConfig_MaxInFlightExplicit(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "users",
			"max_in_flight": "2500",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.MaxInFlight != 2500 {
		t.Errorf("MaxInFlight = %d, want 2500", cfg.MaxInFlight)
	}
}

func TestDynamoDB_ParseConfig_MaxInFlightNonNumeric(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "users",
			"max_in_flight": "twelve",
		},
	})
	assertInvalid(t, err, "dynamodb_config_max_in_flight_invalid")
}

func TestDynamoDB_ParseConfig_MaxInFlightZero(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "users",
			"max_in_flight": "0",
		},
	})
	assertInvalid(t, err, "dynamodb_config_max_in_flight_non_positive")
}

func TestDynamoDB_ParseConfig_MaxInFlightNegative(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "users",
			"max_in_flight": "-3",
		},
	})
	assertInvalid(t, err, "dynamodb_config_max_in_flight_non_positive")
}

func TestDynamoDB_ParseConfig_EndpointOptional(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":   "us-east-1",
			"tables":   "users",
			"endpoint": "http://localhost:8000",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.Endpoint != "http://localhost:8000" {
		t.Errorf("Endpoint = %q, want http://localhost:8000", cfg.Endpoint)
	}
}

func TestDynamoDB_ParseConfig_EndpointAbsentIsEmpty(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.Endpoint != "" {
		t.Errorf("Endpoint = %q, want empty when absent", cfg.Endpoint)
	}
}

func TestDynamoDB_ParseConfig_MinimalHappyPath(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: unexpected error: %v", err)
	}
	if cfg.Region != "us-east-1" {
		t.Errorf("Region = %q, want us-east-1", cfg.Region)
	}
	if len(cfg.Tables) != 1 || cfg.Tables[0] != "users" {
		t.Errorf("Tables = %v, want [users]", cfg.Tables)
	}
	if cfg.AuthMode != dyn.AuthIAM {
		t.Errorf("AuthMode = %v, want %v", cfg.AuthMode, dyn.AuthIAM)
	}
	if cfg.CapacityMode != dyn.CapacityPayPerRequest {
		t.Errorf("CapacityMode = %v, want %v", cfg.CapacityMode, dyn.CapacityPayPerRequest)
	}
	if cfg.MaxInFlight != 1000 {
		t.Errorf("MaxInFlight = %d, want 1000", cfg.MaxInFlight)
	}
	if cfg.AllowScan {
		t.Error("AllowScan default true; want false")
	}
}

func TestDynamoDB_ParseConfig_TablesWhitespaceOnlyEntry(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users,   ,orders",
		},
	})
	assertInvalid(t, err, "dynamodb_config_tables_empty_entry")
}

func TestDynamoDB_ParseConfig_TablesTrailingComma(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region": "us-east-1",
			"tables": "users,",
		},
	})
	assertInvalid(t, err, "dynamodb_config_tables_empty_entry")
}

func TestDynamoDB_ParseConfig_AuthModeCaseSensitive(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "users",
			"auth_mode": "IAM",
		},
	})
	assertInvalid(t, err, "dynamodb_config_auth_mode_unknown")
}

func TestDynamoDB_ParseConfig_MaxInFlightAboveCap(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":        "us-east-1",
			"tables":        "users",
			"max_in_flight": "2000000",
		},
	})
	assertInvalid(t, err, "dynamodb_config_max_in_flight_invalid")
}

func TestDynamoDB_ParseConfig_KeySchemaHashOnly(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":   "us-east-1",
			"tables":   "Users",
			"pk_Users": "id",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: %v", err)
	}
	ks, ok := cfg.KeySchemas["Users"]
	if !ok {
		t.Fatalf("KeySchemas[Users] missing: %v", cfg.KeySchemas)
	}
	if ks.PKName != "id" {
		t.Errorf("PKName = %q, want %q", ks.PKName, "id")
	}
	if ks.SKName != "" {
		t.Errorf("SKName = %q, want empty (hash-only)", ks.SKName)
	}
}

func TestDynamoDB_ParseConfig_KeySchemaComposite(t *testing.T) {
	t.Parallel()
	cfg, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "Orders",
			"pk_Orders": "customer",
			"sk_Orders": "ts",
		},
	})
	if err != nil {
		t.Fatalf("ParseDynamoConfig: %v", err)
	}
	ks := cfg.KeySchemas["Orders"]
	if ks.PKName != "customer" || ks.SKName != "ts" {
		t.Errorf("KeySchemas[Orders] = %+v, want {customer, ts}", ks)
	}
}

func TestDynamoDB_ParseConfig_KeySchemaEmptyAttrRejected(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "Orders",
			"pk_Orders": "",
		},
	})
	assertInvalid(t, err, "dynamodb_config_key_schema_invalid")
}

func TestDynamoDB_ParseConfig_KeySchemaWhitespaceAttrRejected(t *testing.T) {
	t.Parallel()
	_, err := dyn.ParseDynamoConfig(core.ConnectionConfig{
		Options: map[string]string{
			"region":    "us-east-1",
			"tables":    "Orders",
			"sk_Orders": "   ",
		},
	})
	assertInvalid(t, err, "dynamodb_config_key_schema_invalid")
}
