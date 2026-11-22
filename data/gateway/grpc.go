package gateway

import (
	"context"
	"crypto/x509"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

type contextKey int

const principalKey contextKey = 1

type Checker interface {
	Check(ctx context.Context, certs []*x509.Certificate, bearer string) (Principal, error)
}

type GRPCServer struct {
	sdkwire.UnimplementedDataPlaneServer
	core    *Core
	checker Checker
}

// Nil arguments panic.
func NewGRPCServer(core *Core, checker Checker) *GRPCServer {
	if core == nil {
		panic("gateway.NewGRPCServer: core must not be nil")
	}
	if checker == nil {
		panic("gateway.NewGRPCServer: checker must not be nil")
	}
	return &GRPCServer{core: core, checker: checker}
}

func PrincipalFromContext(ctx context.Context) Principal {
	if p, ok := ctx.Value(principalKey).(Principal); ok {
		return p
	}
	return Principal{}
}

// For embedders that terminate auth upstream; the transports set it in their interceptors.
func ContextWithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey, p)
}

func (s *GRPCServer) AuthUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		certs := extractCerts(ctx)
		bearer := extractBearer(ctx)

		principal, err := s.checker.Check(ctx, certs, bearer)
		if err != nil {
			return nil, grpcStatus(err)
		}

		ctx = context.WithValue(ctx, principalKey, principal)
		return handler(ctx, req)
	}
}

// Missing peer or TLS info yields no certs, which Check denies.
func extractCerts(ctx context.Context) []*x509.Certificate {
	p, ok := peer.FromContext(ctx)
	if !ok || p.AuthInfo == nil {
		return nil
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil
	}
	return tlsInfo.State.PeerCertificates
}

func extractBearer(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return ""
	}
	return stripBearerScheme(vals[0])
}

func (s *GRPCServer) Profile(ctx context.Context, req *sdkwire.ProfileRequest) (*sdkwire.ProfileResponse, error) {
	in := ProfileIn{
		Tenant:         req.GetTenant(),
		Source:         req.GetSource(),
		Region:         req.GetRegion(),
		RulesetName:    req.GetRulesetName(),
		RulesetVersion: req.GetRulesetVersion(),
	}
	out, err := s.core.Profile(ctx, in)
	if err != nil {
		return nil, grpcStatus(err)
	}
	resp := &sdkwire.ProfileResponse{
		Metrics: make([]*sdkwire.MetricResultMsg, len(out.Metrics)),
	}
	for i, m := range out.Metrics {
		resp.Metrics[i] = &sdkwire.MetricResultMsg{
			Family: m.Family,
			Column: m.Column,
			Value:  m.Value,
			Passed: m.Passed,
		}
	}
	return resp, nil
}

func (s *GRPCServer) CleansePreview(ctx context.Context, req *sdkwire.CleansePreviewRequest) (*sdkwire.CleansePreviewResponse, error) {
	in := PreviewIn{
		Tenant:     req.GetTenant(),
		OperatorID: req.GetOperatorId(),
		Name:       req.GetName(),
		Version:    req.GetVersion(),
	}
	out, err := s.core.CleansePreview(ctx, in)
	if err != nil {
		return nil, grpcStatus(err)
	}
	preview := out.Result
	resp := &sdkwire.CleansePreviewResponse{
		TenantId:        preview.TenantID,
		SourceId:        preview.SourceID,
		Object:          preview.Object,
		SampleSize:      int64(preview.SampleSize),
		QuarantinedRows: int64(preview.QuarantinedRows),
		Columns:         make([]*sdkwire.ColumnChangeMsg, len(preview.Columns)),
	}
	for i, c := range preview.Columns {
		resp.Columns[i] = &sdkwire.ColumnChangeMsg{
			Column:      c.Column,
			Changed:     int64(c.Changed),
			Quarantined: int64(c.Quarantined),
		}
	}
	return resp, nil
}

func (s *GRPCServer) CleanJobStatus(ctx context.Context, req *sdkwire.CleanJobStatusRequest) (*sdkwire.CleanJobStatusResponse, error) {
	in := StatusIn{
		Tenant: req.GetTenant(),
		JobID:  req.GetJobId(),
	}
	job, err := s.core.CleanJobStatus(ctx, in)
	if err != nil {
		return nil, grpcStatus(err)
	}
	resp := &sdkwire.CleanJobStatusResponse{
		Id:           job.ID,
		State:        job.State,
		ChunksTotal:  int32(job.ChunksTotal),
		ChunksDone:   int32(job.ChunksDone),
		Applied:      int32(job.Applied),
		SkippedFresh: int32(job.SkippedFresh),
		Unchanged:    int32(job.Unchanged),
		Quarantined:  int32(job.Quarantined),
		SealedRoot:   job.SealedRoot,
		Halted:       job.Halted,
		HaltCode:     job.HaltCode,
		QualityDelta: make([]*sdkwire.CleanMetricDeltaMsg, len(job.QualityDelta)),
	}
	for i, d := range job.QualityDelta {
		resp.QualityDelta[i] = &sdkwire.CleanMetricDeltaMsg{
			Family: d.Family,
			Column: d.Column,
			Before: d.Before,
			After:  d.After,
		}
	}
	return resp, nil
}

// The proto tenant is ignored; Core forces the authoritative tenant.
func (s *GRPCServer) FederatedQuery(ctx context.Context, req *sdkwire.FederatedQueryRequest) (*sdkwire.FederatedQueryResponse, error) {
	targets := make([]FederatedTarget, len(req.GetTargets()))
	for i, t := range req.GetTargets() {
		var pred core.FilterDoc
		if wirePred := t.GetPredicates(); wirePred != nil {
			var err error
			if pred, err = sdkwire.FilterDocFromProto(wirePred); err != nil {
				return nil, grpcStatus(err)
			}
		}
		targets[i] = FederatedTarget{
			Source:     t.GetSource(),
			Object:     t.GetObject(),
			Predicates: pred,
			Fields:     t.GetFields(),
		}
	}

	out, err := s.core.FederatedQuery(ctx, FederatedQuery{
		Targets: targets,
		Links:   req.GetLinks(),
		Limit:   int(req.GetLimit()),
	})
	if err != nil {
		return nil, grpcStatus(err)
	}

	// The proto has no parcel field, so a floored read would map to a silent empty result.
	// Refuse instead; the message names the transport, never the floor.
	if out.ParcelWire != "" {
		return nil, grpcStatus(core.New(core.PERMISSION_DENIED,
			"federation: this transport cannot carry a parcel capability; use the HTTP route or /v1/parcel/issue"))
	}

	resp := &sdkwire.FederatedQueryResponse{
		Records:    make([]*sdkwire.FederatedRecordMsg, len(out.Records)),
		RowCount:   int32(out.RowCount),
		Sources:    out.Sources,
		LineageId:  out.LineageID,
		ContentSha: out.ContentSHA,
	}
	for i, rec := range out.Records {
		resp.Records[i] = &sdkwire.FederatedRecordMsg{Fields: rec.Fields}
	}
	return resp, nil
}

// The proto tenant is ignored; Core forces the authoritative tenant.
func (s *GRPCServer) Catalog(ctx context.Context, _ *sdkwire.CatalogRequest) (*sdkwire.CatalogResponse, error) {
	out, err := s.core.Catalog(ctx)
	if err != nil {
		return nil, grpcStatus(err)
	}
	resp := &sdkwire.CatalogResponse{
		Sources: make([]*sdkwire.UnifiedSourceMsg, len(out.Sources)),
	}
	for i, src := range out.Sources {
		resp.Sources[i] = &sdkwire.UnifiedSourceMsg{
			Source:    src.Source,
			AuthState: src.AuthState,
			Objects:   src.Objects,
			Fresh:     src.Fresh,
		}
	}
	return resp, nil
}
