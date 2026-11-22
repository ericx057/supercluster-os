package bigquery_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/bigquery"
)

func baseValid(t *testing.T) bigquery.Config {
	t.Helper()
	return bigquery.Config{
		Project:     "proj",
		Dataset:     "ds",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
}

func TestConfigValidate_EmptyProject(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	c.Project = ""
	if _, err := c.Validate(); err == nil ||
		!strings.Contains(strings.ToLower(err.Error()), "project") {
		t.Fatalf("Validate() err = %v, want error mentioning project", err)
	}
}

func TestConfigValidate_EmptyDataset(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	c.Dataset = ""
	if _, err := c.Validate(); err == nil ||
		!strings.Contains(strings.ToLower(err.Error()), "dataset") {
		t.Fatalf("Validate() err = %v, want error mentioning dataset", err)
	}
}

func TestConfigValidate_ServiceAccountWithoutKeyFile(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	c.Auth = bigquery.AuthServiceAccountJSON
	c.KeyFilePath = ""
	_, err := c.Validate()
	if err == nil {
		t.Fatalf("Validate() = nil err, want error mentioning KeyFilePath")
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "keyfilepath") && !strings.Contains(msg, "key file") {
		t.Fatalf("Validate() err = %v, want substring KeyFilePath or key file", err)
	}
}

func TestConfigValidate_ServiceAccountKeyFileMissing(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	c.Auth = bigquery.AuthServiceAccountJSON
	c.KeyFilePath = filepath.Join(t.TempDir(), "does-not-exist.json")
	_, err := c.Validate()
	if err == nil {
		t.Fatalf("Validate() = nil err, want error for missing key file")
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "does-not-exist.json") &&
		!strings.Contains(msg, "not found") {
		t.Fatalf("Validate() err = %v, want path or 'not found'", err)
	}
}

func TestConfigValidate_ServiceAccountKeyFileExists(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "key.json")
	if err := writeFile(keyPath, []byte("{}")); err != nil {
		t.Fatalf("seed key file: %v", err)
	}
	c := baseValid(t)
	c.Auth = bigquery.AuthServiceAccountJSON
	c.KeyFilePath = keyPath
	if _, err := c.Validate(); err != nil {
		t.Fatalf("Validate() err = %v, want nil", err)
	}
}

func TestConfigValidate_WorkloadIdentity(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	if _, err := c.Validate(); err != nil {
		t.Fatalf("Validate() err = %v, want nil", err)
	}
}

func TestConfigValidate_AuthZero(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	c.Auth = bigquery.AuthStrategy(0)
	_, err := c.Validate()
	if err == nil ||
		!strings.Contains(strings.ToLower(err.Error()), "auth strategy") {
		t.Fatalf("Validate() err = %v, want error mentioning auth strategy", err)
	}
}

func TestConfigValidate_AuthOutOfRange(t *testing.T) {
	t.Parallel()
	c := baseValid(t)
	c.Auth = bigquery.AuthStrategy(99)
	_, err := c.Validate()
	if err == nil ||
		!strings.Contains(strings.ToLower(err.Error()), "unknown") {
		t.Fatalf("Validate() err = %v, want error mentioning unknown", err)
	}
}

func TestConfigValidate_MultipleErrorsJoined(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "",
		Dataset:     "",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
	_, err := c.Validate()
	if err == nil {
		t.Fatalf("Validate() = nil err, want joined errors")
	}
	got := err.Error()
	low := strings.ToLower(got)
	if !strings.Contains(low, "project") || !strings.Contains(low, "dataset") {
		t.Fatalf("Validate() err = %q, want substrings project and dataset", got)
	}
}

func TestStartupWarnings_ServiceAccountInProduction(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "key.json")
	if err := writeFile(keyPath, []byte("{}")); err != nil {
		t.Fatalf("seed key file: %v", err)
	}
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthServiceAccountJSON,
		KeyFilePath: keyPath,
		Environment: bigquery.EnvProduction,
	}
	got := c.StartupWarnings()
	if len(got) != 1 {
		t.Fatalf("StartupWarnings() = %v, want exactly one warning", got)
	}
	w := strings.ToLower(got[0])
	if !strings.Contains(w, "service-account") &&
		!strings.Contains(w, "workload identity") {
		t.Fatalf("warning = %q, want 'service-account' or 'workload identity'", got[0])
	}
}

func TestStartupWarnings_ADCInProduction(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthADC,
		Environment: bigquery.EnvProduction,
	}
	got := c.StartupWarnings()
	if len(got) != 1 {
		t.Fatalf("StartupWarnings() = %v, want exactly one warning", got)
	}
	w := strings.ToLower(got[0])
	if !strings.Contains(w, "non-workload-identity") &&
		!strings.Contains(w, "workload identity") {
		t.Fatalf("warning = %q, want 'non-workload-identity' or 'workload identity'", got[0])
	}
}

func TestStartupWarnings_WorkloadIdentityInProduction(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
	if got := c.StartupWarnings(); len(got) != 0 {
		t.Fatalf("StartupWarnings() = %v, want empty", got)
	}
}

func TestStartupWarnings_ServiceAccountInDevelopment(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthServiceAccountJSON,
		Environment: bigquery.EnvDevelopment,
	}
	if got := c.StartupWarnings(); len(got) != 0 {
		t.Fatalf("StartupWarnings() = %v, want empty in development", got)
	}
}

func TestConfigDefaults_LocationAndQueryTimeout(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
	got, err := c.Validate()
	if err != nil {
		t.Fatalf("Validate() err = %v, want nil", err)
	}
	if got.Location != "US" {
		t.Fatalf("Location = %q, want \"US\"", got.Location)
	}
	if got.DefaultQueryTimeout != 5*time.Minute {
		t.Fatalf("DefaultQueryTimeout = %v, want 5m", got.DefaultQueryTimeout)
	}
}

func TestConfigDefaults_LocationRespectsExplicit(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:             "p",
		Dataset:             "d",
		Auth:                bigquery.AuthWorkloadIdentity,
		Environment:         bigquery.EnvProduction,
		Location:            "EU",
		DefaultQueryTimeout: 90 * time.Second,
	}
	got, err := c.Validate()
	if err != nil {
		t.Fatalf("Validate() err = %v, want nil", err)
	}
	if got.Location != "EU" {
		t.Fatalf("Location = %q, want \"EU\"", got.Location)
	}
	if got.DefaultQueryTimeout != 90*time.Second {
		t.Fatalf("DefaultQueryTimeout = %v, want 90s", got.DefaultQueryTimeout)
	}
}

func TestConfig_StreamingInsertsDefaultFalse(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
	got, err := c.Validate()
	if err != nil {
		t.Fatalf("Validate() err = %v, want nil", err)
	}
	if got.StreamingInsertsEnabled {
		t.Fatalf("StreamingInsertsEnabled = true, want false")
	}
}

func TestConfigValidate_DoesNotMutateReceiver(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
	before := c
	if _, err := c.Validate(); err != nil {
		t.Fatalf("Validate() err = %v, want nil", err)
	}
	if c != before {
		t.Fatalf("Validate() mutated receiver: got %+v, want %+v", c, before)
	}
}

func TestConfigWithDefaults_FillsOnlyZeroFields(t *testing.T) {
	t.Parallel()
	c := bigquery.Config{
		Project:     "p",
		Dataset:     "d",
		Auth:        bigquery.AuthWorkloadIdentity,
		Environment: bigquery.EnvProduction,
	}
	got := c.WithDefaults()
	if got.Location != "US" {
		t.Fatalf("Location = %q, want US", got.Location)
	}
	if got.DefaultQueryTimeout != 5*time.Minute {
		t.Fatalf("DefaultQueryTimeout = %v, want 5m", got.DefaultQueryTimeout)
	}
	if c.Location != "" || c.DefaultQueryTimeout != 0 {
		t.Fatalf("WithDefaults mutated receiver: %+v", c)
	}
	c2 := bigquery.Config{
		Project:             "p",
		Dataset:             "d",
		Auth:                bigquery.AuthWorkloadIdentity,
		Environment:         bigquery.EnvProduction,
		Location:            "asia-northeast1",
		DefaultQueryTimeout: 12 * time.Second,
	}
	got2 := c2.WithDefaults()
	if got2.Location != "asia-northeast1" || got2.DefaultQueryTimeout != 12*time.Second {
		t.Fatalf("WithDefaults overrode explicit values: %+v", got2)
	}
}

func writeFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o600)
}
