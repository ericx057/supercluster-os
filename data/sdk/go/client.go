package sdk

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type Metric struct {
	Family string
	Column string
	Value  float64
	Passed bool
}

type ColumnChange struct {
	Column      string
	Changed     int64
	Quarantined int64
}

type Preview struct {
	TenantID        string
	SourceID        string
	Object          string
	SampleSize      int64
	QuarantinedRows int64
	Columns         []ColumnChange
}

type MetricDelta struct {
	Family string
	Column string
	Before float64
	After  float64
}

type JobStatus struct {
	ID           string
	State        string
	ChunksTotal  int32
	ChunksDone   int32
	Applied      int32
	SkippedFresh int32
	Unchanged    int32
	Quarantined  int32
	SealedRoot   string
	Halted       bool
	HaltCode     string
	QualityDelta []MetricDelta
}

type Client struct {
	conn sdkwire.DataPlaneClient
	raw  *grpc.ClientConn
}

func newClient(cc *grpc.ClientConn) *Client {
	return &Client{
		conn: sdkwire.NewDataPlaneClient(cc),
		raw:  cc,
	}
}

func (c *Client) Close() error {
	if c.raw != nil {
		return c.raw.Close()
	}
	return nil
}

// DialOpts needs either TLSConfig or CertPEM+KeyPEM (CAPEM optional); TLS 1.3 is always enforced.
type DialOpts struct {
	TLSConfig *tls.Config

	CertPEM []byte
	KeyPEM  []byte
	CAPEM   []byte

	Bearer string
}

// Dial connects over mTLS and sends opts.Bearer as the authorization header on every RPC.
func Dial(addr string, opts DialOpts, extraDialOpts ...grpc.DialOption) (*Client, error) {
	tlsCfg, err := buildTLSConfig(opts)
	if err != nil {
		return nil, fmt.Errorf("sdk.Dial: %w", err)
	}

	dialOpts := make([]grpc.DialOption, 0, len(extraDialOpts)+2)
	dialOpts = append(dialOpts, extraDialOpts...)
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithPerRPCCredentials(bearerCreds{token: opts.Bearer}),
	)

	cc, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("sdk.Dial: grpc.NewClient: %w", err)
	}
	return &Client{conn: sdkwire.NewDataPlaneClient(cc), raw: cc}, nil
}

func buildTLSConfig(opts DialOpts) (*tls.Config, error) {
	if opts.TLSConfig != nil {
		if opts.TLSConfig.InsecureSkipVerify {
			return nil, errors.New("TLSConfig.InsecureSkipVerify is forbidden")
		}
		cfg := opts.TLSConfig.Clone()
		cfg.MinVersion = tls.VersionTLS13
		return cfg, nil
	}

	if len(opts.CertPEM) == 0 || len(opts.KeyPEM) == 0 {
		return nil, errors.New("TLS material required: provide TLSConfig or CertPEM+KeyPEM")
	}

	cert, err := tls.X509KeyPair(opts.CertPEM, opts.KeyPEM)
	if err != nil {
		return nil, fmt.Errorf("parse client cert/key: %w", err)
	}

	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
	}

	if len(opts.CAPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(opts.CAPEM) {
			return nil, errors.New("parse CA bundle: no valid PEM certificates found")
		}
		cfg.RootCAs = pool
	}

	return cfg, nil
}

type bearerCreds struct {
	token string
}

func (b bearerCreds) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + b.token,
	}, nil
}

func (b bearerCreds) RequireTransportSecurity() bool { return true }

func decodeError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return err
	}

	for _, detail := range st.Details() {
		env, ok := detail.(*sdkwire.ErrorEnvelope)
		if !ok {
			continue
		}
		coreErr := sdkwire.ErrorFromEnvelope(env)
		if coreErr == nil || coreErr.Code == core.OK {
			coreErr = &core.Error{
				Code:    core.INTERNAL_ERROR,
				Message: env.GetMessage(),
			}
		}
		mapped := FromError(coreErr)
		if rl, isRL := mapped.(*RateLimited); isRL && env.GetRetryAfterMs() > 0 {
			rl.RetryAfterMs = env.GetRetryAfterMs()
		}
		return mapped
	}

	coreErr := &core.Error{
		Code:    core.INTERNAL_ERROR,
		Message: st.Message(),
	}
	return FromError(coreErr)
}

func (c *Client) Profile(ctx context.Context, tenant, source, region, rulesetName string, rulesetVersion int64) ([]Metric, error) {
	req := &sdkwire.ProfileRequest{
		Tenant:         tenant,
		Source:         source,
		Region:         region,
		RulesetName:    rulesetName,
		RulesetVersion: rulesetVersion,
	}
	resp, err := c.conn.Profile(ctx, req)
	if err != nil {
		return nil, decodeError(err)
	}

	msgs := resp.GetMetrics()
	out := make([]Metric, len(msgs))
	for i, m := range msgs {
		out[i] = Metric{
			Family: m.GetFamily(),
			Column: m.GetColumn(),
			Value:  m.GetValue(),
			Passed: m.GetPassed(),
		}
	}
	return out, nil
}

func (c *Client) CleansePreview(ctx context.Context, tenant, operatorID, name string, version int64) (Preview, error) {
	req := &sdkwire.CleansePreviewRequest{
		Tenant:     tenant,
		OperatorId: operatorID,
		Name:       name,
		Version:    version,
	}
	resp, err := c.conn.CleansePreview(ctx, req)
	if err != nil {
		return Preview{}, decodeError(err)
	}

	cols := resp.GetColumns()
	out := Preview{
		TenantID:        resp.GetTenantId(),
		SourceID:        resp.GetSourceId(),
		Object:          resp.GetObject(),
		SampleSize:      resp.GetSampleSize(),
		QuarantinedRows: resp.GetQuarantinedRows(),
		Columns:         make([]ColumnChange, len(cols)),
	}
	for i, col := range cols {
		out.Columns[i] = ColumnChange{
			Column:      col.GetColumn(),
			Changed:     col.GetChanged(),
			Quarantined: col.GetQuarantined(),
		}
	}
	return out, nil
}

func (c *Client) CleanJobStatus(ctx context.Context, tenant, jobID string) (JobStatus, error) {
	req := &sdkwire.CleanJobStatusRequest{
		Tenant: tenant,
		JobId:  jobID,
	}
	resp, err := c.conn.CleanJobStatus(ctx, req)
	if err != nil {
		return JobStatus{}, decodeError(err)
	}

	deltas := resp.GetQualityDelta()
	job := JobStatus{
		ID:           resp.GetId(),
		State:        resp.GetState(),
		ChunksTotal:  resp.GetChunksTotal(),
		ChunksDone:   resp.GetChunksDone(),
		Applied:      resp.GetApplied(),
		SkippedFresh: resp.GetSkippedFresh(),
		Unchanged:    resp.GetUnchanged(),
		Quarantined:  resp.GetQuarantined(),
		SealedRoot:   resp.GetSealedRoot(),
		Halted:       resp.GetHalted(),
		HaltCode:     resp.GetHaltCode(),
		QualityDelta: make([]MetricDelta, len(deltas)),
	}
	for i, d := range deltas {
		job.QualityDelta[i] = MetricDelta{
			Family: d.GetFamily(),
			Column: d.GetColumn(),
			Before: d.GetBefore(),
			After:  d.GetAfter(),
		}
	}
	return job, nil
}
