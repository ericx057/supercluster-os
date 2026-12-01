//go:build snowflake_sdk

package snowflake

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	gosnowflake "github.com/snowflakedb/gosnowflake/v2"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const fetchChunkRows = 1000

// Fixed cost per column so a hostile row cannot inflate the reported size.
const rowByteApproxPerColumn int64 = 16

type SDKDriver struct {
	db     *sql.DB
	config Config
}

// Not a DSN: gosnowflake forwards unknown query parameters as session parameters, so labels like password_source would reach Snowflake.
// The credential resolves here and again per pooled connection, so rotated secrets apply without a restart.
func NewSDKDriver(cfg Config) (*SDKDriver, error) {
	validated, err := cfg.Validate()
	if err != nil {
		return nil, err
	}
	if _, err := sdkConfig(validated); err != nil {
		return nil, err
	}
	db := sql.OpenDB(resolvingConnector{cfg: validated})
	return &SDKDriver{db: db, config: validated}, nil
}

type resolvingConnector struct{ cfg Config }

func (c resolvingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	sfConfig, err := sdkConfig(c.cfg)
	if err != nil {
		return nil, err
	}
	return gosnowflake.NewConnector(gosnowflake.SnowflakeDriver{}, sfConfig).Connect(ctx)
}

func (resolvingConnector) Driver() driver.Driver { return gosnowflake.SnowflakeDriver{} }

func sdkConfig(cfg Config) (gosnowflake.Config, error) {
	resolve := cfg.ResolveCredential
	if resolve == nil {
		resolve = resolveCredentialLabel
	}
	account, region := splitAccountRegion(cfg.Account, cfg.Region)
	sfConfig := gosnowflake.Config{
		Account:   account,
		User:      cfg.User,
		Role:      cfg.Role,
		Warehouse: cfg.Warehouse,
		Database:  cfg.Database,
		Schema:    cfg.Schema,
		Region:    region,
		Host:      cfg.Host,
	}
	switch cfg.Auth {
	case AuthKeyPair:
		pemBytes, err := []byte(cfg.PrivateKeyPEM), error(nil)
		if len(pemBytes) == 0 {
			if pemBytes, err = os.ReadFile(cfg.PrivateKeyPath); err != nil {
				return gosnowflake.Config{}, fmt.Errorf("snowflake: read private key: %w", err)
			}
		}
		var passphrase string
		if cfg.PrivateKeyPassphraseSource != "" {
			if passphrase, err = resolve(cfg.PrivateKeyPassphraseSource); err != nil {
				return gosnowflake.Config{}, fmt.Errorf("snowflake: private key passphrase: %w", err)
			}
		}
		key, err := parseRSAPrivateKey(pemBytes, passphrase)
		if err != nil {
			return gosnowflake.Config{}, err
		}
		sfConfig.Authenticator = gosnowflake.AuthTypeJwt
		sfConfig.PrivateKey = key
	case AuthOAuth:
		tok, err := resolve(cfg.OAuthTokenSource)
		if err != nil {
			return gosnowflake.Config{}, fmt.Errorf("snowflake: oauth token: %w", err)
		}
		sfConfig.Authenticator = gosnowflake.AuthTypeOAuth
		sfConfig.Token = tok
	case AuthPassword:
		pw, err := resolve(cfg.PasswordSource)
		if err != nil {
			return gosnowflake.Config{}, fmt.Errorf("snowflake: password: %w", err)
		}
		sfConfig.Authenticator = gosnowflake.AuthTypeSnowflake
		sfConfig.Password = pw
	default:
		return gosnowflake.Config{}, fmt.Errorf("snowflake: unknown auth strategy %s", cfg.Auth.String())
	}
	if cfg.DialFunc != nil {
		// Replaces the SDK revocation-checking transport; chain and hostname verification still apply.
		// No proxy: through one, DialFunc would vet the proxy address instead of the Snowflake host.
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		transport.DialContext = cfg.DialFunc
		sfConfig.Transporter = transport
	}
	return sfConfig, nil
}

func resolveCredentialLabel(source string) (string, error) {
	switch {
	case strings.HasPrefix(source, "env:"):
		name := strings.TrimPrefix(strings.TrimPrefix(source, "env:"), "//")
		v := os.Getenv(name)
		if v == "" {
			return "", fmt.Errorf("snowflake: credential env %q empty", name)
		}
		return v, nil
	case strings.HasPrefix(source, "file:"):
		path := strings.TrimPrefix(source, "file:")
		if strings.HasPrefix(path, "//") {
			path = strings.TrimPrefix(path, "//")
		}
		b, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return "", fmt.Errorf("snowflake: read credential file: %w", err)
		}
		v := strings.TrimRight(string(b), "\r\n")
		if v == "" {
			return "", fmt.Errorf("snowflake: credential file %q empty", path)
		}
		return v, nil
	default:
		// The source is not echoed: a misconfigured one may be the secret itself.
		return "", errors.New("snowflake: unsupported credential source (want env: or file:)")
	}
}

// SYSTEM$LAST_WAREHOUSE_RESUMED() is read before and after, so WAREHOUSE_RESUMED fires only when this submission woke the warehouse.
func (s *SDKDriver) SubmitJob(ctx context.Context, req SubmitRequest) (SubmitResponse, error) {
	asyncCtx := gosnowflake.WithAsyncMode(ctx)
	conn, err := s.db.Conn(asyncCtx)
	if err != nil {
		return SubmitResponse{}, fmt.Errorf("snowflake: acquire conn: %w", err)
	}
	defer func() { _ = conn.Close() }()
	resumedBefore := s.readWarehouseResumeTS(ctx, conn)
	// The SDK sends the QueryID synchronously before QueryContext returns.
	idCh := make(chan string, 1)
	rows, err := conn.QueryContext(gosnowflake.WithQueryIDChan(asyncCtx, idCh), req.SQL, paramArgs(req.Parameters)...)
	if err != nil {
		return SubmitResponse{}, err
	}
	var queryID string
	select {
	case queryID = <-idCh:
	default:
	}
	_ = rows.Close()
	if queryID == "" {
		return SubmitResponse{}, fmt.Errorf("snowflake: submit returned no query id")
	}
	resumedAfter := s.readWarehouseResumeTS(ctx, conn)
	resumed := resumedAfter != "" && resumedAfter > resumedBefore
	return SubmitResponse{
		Handle:           JobHandle{QueryID: queryID},
		WarehouseName:    s.config.Warehouse,
		WarehouseResumed: resumed,
	}, nil
}

func (s *SDKDriver) PollJob(ctx context.Context, h JobHandle) (base.JobState, error) {
	const stmt = "SELECT SYSTEM$QUERY_STATUS(?)"
	row := s.db.QueryRowContext(ctx, stmt, h.QueryID)
	var status string
	if err := row.Scan(&status); err != nil {
		return base.JobFailed, err
	}
	return mapStatus(status), nil
}

func (s *SDKDriver) CancelJob(ctx context.Context, h JobHandle) error {
	const stmt = "SELECT SYSTEM$CANCEL_QUERY(?)"
	_, err := s.db.ExecContext(ctx, stmt, h.QueryID)
	return err
}

func (s *SDKDriver) EstimateCredits(ctx context.Context, req SubmitRequest) (CreditsEstimate, error) {
	stmt := "EXPLAIN USING JSON " + req.SQL
	row := s.db.QueryRowContext(ctx, stmt, paramArgs(req.Parameters)...)
	var plan string
	if err := row.Scan(&plan); err != nil {
		return CreditsEstimate{}, err
	}
	credits := parseCreditsFromPlan(plan)
	return CreditsEstimate{CreditsApprox: credits}, nil
}

// Results larger than fetchChunkRows return FEATURE_DISABLED rather than truncating.
func (s *SDKDriver) FetchChunk(ctx context.Context, h JobHandle, _ string) (base.Chunk, error) {
	asyncCtx := gosnowflake.WithFetchResultByID(ctx, h.QueryID)
	sqlRows, err := s.db.QueryContext(asyncCtx, "")
	if err != nil {
		return base.Chunk{}, err
	}
	defer func() { _ = sqlRows.Close() }()
	cols, err := sqlRows.Columns()
	if err != nil {
		return base.Chunk{}, fmt.Errorf("snowflake: FetchChunk columns: %w", err)
	}
	colTypes, err := sqlRows.ColumnTypes()
	if err != nil {
		return base.Chunk{}, fmt.Errorf("snowflake: FetchChunk column types: %w", err)
	}
	columnCount := len(cols)
	outRows := make([]core.Row, 0, fetchChunkRows)
	var byteCount int64
	for i := 0; i < fetchChunkRows; i++ {
		if !sqlRows.Next() {
			break
		}
		vals := make([]any, columnCount)
		scanArgs := make([]any, columnCount)
		for j := range vals {
			scanArgs[j] = &vals[j]
		}
		if err := sqlRows.Scan(scanArgs...); err != nil {
			return base.Chunk{}, fmt.Errorf("snowflake: FetchChunk scan: %w", err)
		}
		for j, ct := range colTypes {
			_, scale, _ := ct.DecimalSize()
			vals[j] = normalizeSFValue(ct.DatabaseTypeName(), scale, vals[j])
		}
		row := core.Row{Values: vals}
		outRows = append(outRows, row)
		byteCount += rowSizeApprox(row)
	}
	if err := sqlRows.Err(); err != nil {
		return base.Chunk{}, fmt.Errorf("snowflake: FetchChunk iter: %w", err)
	}
	// Probe past the cap to distinguish a clean drain from truncation.
	if len(outRows) == fetchChunkRows && sqlRows.Next() {
		return base.Chunk{}, core.New(
			core.FEATURE_DISABLED,
			"snowflake: result exceeds the chunk cap; pagination not yet implemented",
		)
	}
	return base.Chunk{
		Rows:    outRows,
		Columns: cols,
		Bytes:   byteCount,
		Done:    true,
	}, nil
}

func (s *SDKDriver) Close() error { return s.db.Close() }

func paramArgs(params []core.Parameter) []any {
	out := make([]any, 0, len(params))
	for _, p := range params {
		out = append(out, sql.Named(p.Name, p.Value))
	}
	return out
}

func mapStatus(s string) base.JobState {
	switch strings.ToUpper(s) {
	case "SUCCESS":
		return base.JobSucceeded
	case "FAILED_WITH_ERROR", "FAILED_WITH_INCIDENT", "INTERNAL_ERROR":
		return base.JobFailed
	case "CANCELED", "CANCELLED":
		return base.JobCancelled
	case "QUEUED", "QUEUED_REPAIRING_WAREHOUSE", "RESUMING_WAREHOUSE":
		return base.JobPending
	default:
		return base.JobRunning
	}
}

// Snowflake timestamps sort lexically, so callers compare pre/post values with >.
func (s *SDKDriver) readWarehouseResumeTS(ctx context.Context, conn *sql.Conn) string {
	const stmt = "SELECT SYSTEM$LAST_WAREHOUSE_RESUMED()"
	row := conn.QueryRowContext(ctx, stmt)
	var raw string
	if err := row.Scan(&raw); err != nil {
		return ""
	}
	if raw == "NULL" {
		return ""
	}
	return raw
}

// "credits" may appear at any depth; every numeric value under that key is summed.
// An unparseable plan yields 0, which the runner treats as no estimate.
func parseCreditsFromPlan(plan string) float64 {
	dec := json.NewDecoder(bytes.NewReader([]byte(plan)))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return 0
	}
	return sumCreditsField(root)
}

func sumCreditsField(v any) float64 {
	switch t := v.(type) {
	case map[string]any:
		var total float64
		for k, child := range t {
			if k == "credits" {
				switch n := child.(type) {
				case json.Number:
					if f, err := n.Float64(); err == nil {
						total += f
					}
				case float64:
					total += n
				}
				continue
			}
			total += sumCreditsField(child)
		}
		return total
	case []any:
		var total float64
		for _, child := range t {
			total += sumCreditsField(child)
		}
		return total
	default:
		return 0
	}
}

func rowSizeApprox(row core.Row) int64 {
	return int64(len(row.Values)) * rowByteApproxPerColumn
}

func sdkErrorCodes(err error) (int, string, bool) {
	var se *gosnowflake.SnowflakeError
	if !errors.As(err, &se) {
		return 0, "", false
	}
	return se.Number, se.SQLState, true
}
