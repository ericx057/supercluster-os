package bigquery

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/civil"

	bq "cloud.google.com/go/bigquery"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const fetchChunkRows = 1000

// BIGNUMERIC scale; rendering at it keeps NUMERIC and BIGNUMERIC values exact.
const bigNumericMaxScale = 38

// Fixed cost per column so a hostile row cannot inflate the reported size.
const rowByteApproxPerColumn = 16

type SDKDriver struct {
	client *bq.Client
	config Config
}

func NewSDKDriver(ctx context.Context, cfg Config) (*SDKDriver, error) {
	validated, err := cfg.Validate()
	if err != nil {
		return nil, fmt.Errorf("bigquery: NewSDKDriver: %w", err)
	}
	opts, err := sdkClientOptions(validated)
	if err != nil {
		return nil, err
	}
	client, err := bq.NewClient(ctx, validated.Project, opts...)
	if err != nil {
		return nil, fmt.Errorf("bigquery: NewClient: %w", err)
	}
	client.Location = validated.Location
	return &SDKDriver{
		client: client,
		config: validated,
	}, nil
}

func sdkClientOptions(cfg Config) ([]option.ClientOption, error) {
	switch cfg.Auth {
	case AuthWorkloadIdentity, AuthADC:
		return nil, nil
	case AuthServiceAccountJSON:
		if len(cfg.KeyJSON) > 0 {
			//lint:ignore SA1019 see the comment below.
			return []option.ClientOption{option.WithCredentialsJSON([]byte(cfg.KeyJSON))}, nil
		}
		if cfg.KeyFilePath == "" {
			return nil, errors.New("bigquery: NewSDKDriver: KeyFilePath required for service_account_json")
		}
		keyJSON, err := os.ReadFile(cfg.KeyFilePath)
		if err != nil {
			return nil, fmt.Errorf("bigquery: NewSDKDriver: read key file: %w", err)
		}
		// WithCredentialsJSON is deprecated, but its replacement (google-cloud-go/auth) is not stable in the pinned SDK.
		// ADC and workload identity remain the preferred production modes.
		//lint:ignore SA1019 deprecated alternative is unstable in pinned SDK version; see comment above.
		return []option.ClientOption{option.WithCredentialsJSON(keyJSON)}, nil
	default:
		return nil, fmt.Errorf("bigquery: NewSDKDriver: unknown auth strategy %s", cfg.Auth)
	}
}

func (s *SDKDriver) SubmitJob(ctx context.Context, req SubmitRequest) (JobHandle, error) {
	q := s.buildQuery(req)
	queryCtx, cancel := derivedDeadline(ctx, req.Deadline)
	defer cancel()
	job, err := q.Run(queryCtx)
	if err != nil {
		return JobHandle{}, fmt.Errorf("bigquery: SubmitJob: %w", err)
	}
	return JobHandle{
		JobID:    job.ID(),
		Project:  job.ProjectID(),
		Location: job.Location(),
	}, nil
}

func (s *SDKDriver) PollJob(ctx context.Context, h JobHandle) (base.JobState, error) {
	job, err := s.resolveJob(ctx, h)
	if err != nil {
		return base.JobPending, err
	}
	status, err := job.Status(ctx)
	if err != nil {
		return base.JobPending, fmt.Errorf("bigquery: PollJob: %w", err)
	}
	return mapSDKState(status), nil
}

func (s *SDKDriver) CancelJob(ctx context.Context, h JobHandle) error {
	job, err := s.resolveJob(ctx, h)
	if err != nil {
		return err
	}
	if err := job.Cancel(ctx); err != nil {
		return fmt.Errorf("bigquery: CancelJob: %w", err)
	}
	return nil
}

// CacheHit defaults to false when the SDK snapshot omits query stats.
func (s *SDKDriver) DryRun(ctx context.Context, req SubmitRequest) (DryRunResult, error) {
	q := s.buildQuery(req)
	q.DryRun = true
	queryCtx, cancel := derivedDeadline(ctx, req.Deadline)
	defer cancel()
	job, err := q.Run(queryCtx)
	if err != nil {
		return DryRunResult{}, fmt.Errorf("bigquery: DryRun: %w", err)
	}
	status := job.LastStatus()
	if status == nil || status.Statistics == nil {
		return DryRunResult{}, nil
	}
	queryStats, ok := status.Statistics.Details.(*bq.QueryStatistics)
	if !ok || queryStats == nil {
		return DryRunResult{
			BytesProcessed: status.Statistics.TotalBytesProcessed,
		}, nil
	}
	return DryRunResult{
		BytesProcessed: queryStats.TotalBytesProcessed,
		CacheHit:       queryStats.CacheHit,
	}, nil
}

// Empty payloads short-circuit: the streaming RPC rejects zero rows.
func (s *SDKDriver) StreamingInsert(ctx context.Context, table TableRef, rows []Row) error {
	if len(rows) == 0 {
		return nil
	}
	inserter := s.client.Dataset(table.Dataset).Table(table.Table).Inserter()
	savers := make([]*mapValueSaver, 0, len(rows))
	for _, r := range rows {
		savers = append(savers, &mapValueSaver{
			insertID: r.InsertID,
			values:   r.Values,
		})
	}
	if err := inserter.Put(ctx, savers); err != nil {
		return fmt.Errorf("bigquery: StreamingInsert: %w", err)
	}
	return nil
}

// Results larger than fetchChunkRows return FEATURE_DISABLED rather than truncating.
func (s *SDKDriver) FetchChunk(ctx context.Context, h JobHandle, _ string) (base.Chunk, error) {
	job, err := s.resolveJob(ctx, h)
	if err != nil {
		return base.Chunk{}, err
	}
	it, err := job.Read(ctx)
	if err != nil {
		return base.Chunk{}, fmt.Errorf("bigquery: FetchChunk: %w", err)
	}
	rows := make([]core.Row, 0, fetchChunkRows)
	var bytes int64
	for i := 0; i < fetchChunkRows; i++ {
		var vals []bq.Value
		if err := it.Next(&vals); err != nil {
			if errors.Is(err, iterator.Done) {
				break
			}
			return base.Chunk{}, fmt.Errorf("bigquery: FetchChunk: %w", err)
		}
		row := core.Row{Values: make([]any, len(vals))}
		for j, v := range vals {
			row.Values[j] = normalizeBQValue(v)
		}
		rows = append(rows, row)
		bytes += rowSizeApprox(row)
	}
	// Probe one past the cap to tell a clean drain from truncation.
	if len(rows) == fetchChunkRows {
		var probe []bq.Value
		switch probeErr := it.Next(&probe); {
		case errors.Is(probeErr, iterator.Done):
		case probeErr != nil:
			return base.Chunk{}, fmt.Errorf("bigquery: FetchChunk: %w", probeErr)
		default:
			return base.Chunk{}, core.New(
				core.FEATURE_DISABLED,
				"bigquery: result exceeds the chunk cap; pagination not yet implemented",
			)
		}
	}
	return base.Chunk{
		Rows:    rows,
		Columns: schemaColumnNames(it.Schema),
		Bytes:   bytes,
		Done:    true,
	}, nil
}

func (s *SDKDriver) Close() error {
	if s.client == nil {
		return nil
	}
	if err := s.client.Close(); err != nil {
		return fmt.Errorf("bigquery: Close: %w", err)
	}
	return nil
}

func (s *SDKDriver) buildQuery(req SubmitRequest) *bq.Query {
	q := s.client.Query(req.SQL)
	q.Labels = req.Labels
	q.DefaultProjectID = req.Project
	q.DefaultDatasetID = req.Dataset
	q.Location = s.config.Location
	q.Parameters = convertParameters(req.Parameters)
	return q
}

// JobFromIDLocation honours location, so regional jobs round-trip.
func (s *SDKDriver) resolveJob(ctx context.Context, h JobHandle) (*bq.Job, error) {
	job, err := s.client.JobFromIDLocation(ctx, h.JobID, h.Location)
	if err != nil {
		return nil, fmt.Errorf("bigquery: resolveJob: %w", err)
	}
	return job, nil
}

// Kind is not forwarded; the SDK infers the type from the Go value.
func convertParameters(params []core.Parameter) []bq.QueryParameter {
	if len(params) == 0 {
		return nil
	}
	out := make([]bq.QueryParameter, 0, len(params))
	for _, p := range params {
		out = append(out, bq.QueryParameter{
			Name:  p.Name,
			Value: p.Value,
		})
	}
	return out
}

func derivedDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if deadline.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, deadline)
}

// A nil status maps to JobPending so callers never see a terminal state the SDK has not observed.
func mapSDKState(status *bq.JobStatus) base.JobState {
	if status == nil {
		return base.JobPending
	}
	switch status.State {
	case bq.Pending, bq.StateUnspecified:
		return base.JobPending
	case bq.Running:
		return base.JobRunning
	case bq.Done:
		if status.Err() != nil {
			return base.JobFailed
		}
		return base.JobSucceeded
	default:
		return base.JobPending
	}
}

type mapValueSaver struct {
	insertID string
	values   map[string]any
}

func (m *mapValueSaver) Save() (map[string]bq.Value, string, error) {
	out := make(map[string]bq.Value, len(m.values))
	for k, v := range m.values {
		out[k] = v
	}
	return out, m.insertID, nil
}

func rowSizeApprox(row core.Row) int64 {
	return int64(len(row.Values)) * rowByteApproxPerColumn
}

// The SDK populates it.Schema only after the first it.Next call.
func schemaColumnNames(schema bq.Schema) []string {
	if len(schema) == 0 {
		return nil
	}
	cols := make([]string, len(schema))
	for i, f := range schema {
		cols[i] = f.Name
	}
	return cols
}

var _ Driver = (*SDKDriver)(nil)

// normalizeBQValue maps SDK-specific scalars onto plain Go types: DATE and
// DATETIME to UTC time.Time, NUMERIC to an exact decimal string.
func normalizeBQValue(v bq.Value) any {
	switch t := v.(type) {
	case civil.Date:
		return t.In(time.UTC)
	case civil.DateTime:
		return t.In(time.UTC)
	case civil.Time:
		return t.String()
	case *big.Rat:
		if t.IsInt() {
			return t.Num().String()
		}
		return strings.TrimRight(t.FloatString(bigNumericMaxScale), "0")
	}
	return v
}
