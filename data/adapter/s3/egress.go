package s3

type EgressOp string

const (
	EgressOpGet    EgressOp = "get"
	EgressOpList   EgressOp = "list"
	EgressOpHead   EgressOp = "head"
	EgressOpPut    EgressOp = "put"
	EgressOpDelete EgressOp = "delete"
	EgressOpCopy   EgressOp = "copy"
	EgressOpStream EgressOp = "stream"
)

var allEgressOps = [...]EgressOp{
	EgressOpGet,
	EgressOpList,
	EgressOpHead,
	EgressOpPut,
	EgressOpDelete,
	EgressOpCopy,
	EgressOpStream,
}

// Returns a fresh slice each call.
func AllEgressOps() []EgressOp {
	out := make([]EgressOp, len(allEgressOps))
	copy(out, allEgressOps[:])
	return out
}

// Non-positive counts are no-ops. Before Connect, bytes land under the "|" key.
func (s *S3Adapter) RecordEgress(op EgressOp, bytes int64) {
	if bytes <= 0 {
		return
	}
	s.mu.Lock()
	tenant := s.tenant
	sourceID := s.sourceID
	s.mu.Unlock()

	s.Egress().Record(tenant, sourceID, bytes)
}
