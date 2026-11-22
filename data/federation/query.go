package federation

import (
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/federation/catalog"
	"github.com/ericx057/supercluster-dataplane/data/result"
)

// FederatedQuery is typed intent, never a string query language.
type FederatedQuery struct {
	Targets []Target
	// Links empty means union.
	Links []LinkRef
	// ResolvedLinks is set only by parcel replay. No transport may ever populate it:
	// a caller-chosen join key would bypass the operator's declared links.
	ResolvedLinks []catalog.EntityLink
	// Limit is clamped by maxJoinedRows.
	Limit int
	// Aggregate, when set, returns k-suppressed groups over one target instead of rows.
	Aggregate *AggregateSpec
}

type Target struct {
	Source string
	Object string
	// Predicates is the typed filter AST. Adapters translate this to
	// native protocol; the planner splits into pushed/residual predicates.
	Predicates core.FilterDoc
	Fields     []string
}

type LinkRef struct {
	Name string
}

// FederatedResult carries only already-redacted records, counts and provenance
// handles.
type FederatedResult struct {
	Records []FederatedRecord
	// RowCount must equal len(Records).
	RowCount   int
	Sources    []string
	LineageID  string
	ContentSHA string
	// Truncated reports that some leg filled its pushed limit, so Records may be an
	// unstable prefix of the matching rows.
	Truncated bool
	// Kinds maps each record key to the column kind it was read as; a key absent here is a string.
	Kinds map[string]result.ColumnKind
	// OriginKinds is Kinds per target for a multi-target union, where same-named columns may differ in type.
	OriginKinds map[RecordOrigin]map[string]result.ColumnKind
	// JoinedRightSource owns the `<source>__<column>` keys; empty without a join.
	JoinedRightSource string
	// ParcelDigest is the keyed parcel identifier, set only on redemption. It is an
	// HMAC, so it discloses nothing without the seal key.
	ParcelDigest string
	// ParcelWire is set on a floored direct read, with Records nil and RowCount 0.
	ParcelWire string
	// Aggregate is the governed aggregate result; Records is nil when it is set.
	Aggregate *AggregateResult
}

// FederatedRecord.Fields carries only post-redaction string scalars.
type FederatedRecord struct {
	Fields map[string]string
	// Origin is the target a multi-target union row came from; zero for single-target reads and joins.
	Origin RecordOrigin
}

// RecordOrigin names the target (source and object) a union row was read from.
type RecordOrigin struct {
	Source string `json:"source"`
	Object string `json:"object"`
}
