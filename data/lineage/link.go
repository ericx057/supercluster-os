package lineage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	maxTenantLen = 256

	maxLinkFieldLen = 512

	rowHashLen = 64

	clockFutureSkew = time.Minute

	// Outlives realistic re-ingestion of audit logs while rejecting decade-old replays.
	clockMaxAge = 7 * 365 * 24 * time.Hour
)

var allowedOperations = []string{
	"BATCH_WRITE",
	"DELETE",
	"GET",
	"INSERT",
	"SELECT",
	"UPDATE",
	"UPSERT",
}

var allowedOperationsSet = func() map[string]struct{} {
	m := make(map[string]struct{}, len(allowedOperations))
	for _, op := range allowedOperations {
		m[op] = struct{}{}
	}
	return m
}()

var nowFn = time.Now

type LinkRecord struct {
	LinkID string

	Tenant string

	MutationResultID ResultID

	DerivedFrom []ResultID

	RowHashes []string

	Source string

	Operation string

	Target string

	Timestamp time.Time
}

type LinkInput struct {
	LinkID           string
	Tenant           string
	MutationResultID ResultID
	DerivedFrom      []ResultID
	RowHashes        []string
	Source           string
	Operation        string
	Target           string
	Timestamp        time.Time
}

func BuildLinkRecord(in LinkInput) (LinkRecord, error) {
	if err := validateCanonicalV4(in.LinkID); err != nil {
		return LinkRecord{}, fmt.Errorf("link_record: link_id: %w", err)
	}
	if err := validateTenant(in.Tenant); err != nil {
		return LinkRecord{}, err
	}
	if err := in.MutationResultID.Validate(); err != nil {
		return LinkRecord{}, fmt.Errorf("link_record: mutation_result_id: %w", err)
	}
	if err := validateDerivedFrom(in.DerivedFrom); err != nil {
		return LinkRecord{}, err
	}
	if err := validateRowHashes(in.RowHashes); err != nil {
		return LinkRecord{}, err
	}
	if err := validateLinkField("source", in.Source); err != nil {
		return LinkRecord{}, err
	}
	if err := validateLinkField("target", in.Target); err != nil {
		return LinkRecord{}, err
	}
	if err := validateLinkField("operation", in.Operation); err != nil {
		return LinkRecord{}, err
	}
	if !IsAllowedOperation(in.Operation) {
		return LinkRecord{}, fmt.Errorf("link_record: operation: unknown verb %q: %w", in.Operation, ErrInvalidLinkField)
	}
	if err := validateTimestamp(in.Timestamp); err != nil {
		return LinkRecord{}, err
	}

	derivedCopy := make([]ResultID, len(in.DerivedFrom))
	copy(derivedCopy, in.DerivedFrom)

	var hashCopy []string
	if len(in.RowHashes) > 0 {
		hashCopy = make([]string, len(in.RowHashes))
		copy(hashCopy, in.RowHashes)
	}

	return LinkRecord{
		LinkID:           in.LinkID,
		Tenant:           in.Tenant,
		MutationResultID: in.MutationResultID,
		DerivedFrom:      derivedCopy,
		RowHashes:        hashCopy,
		Source:           in.Source,
		Operation:        in.Operation,
		Target:           in.Target,
		Timestamp:        in.Timestamp,
	}, nil
}

func validateTenant(t string) error {
	if t == "" {
		return fmt.Errorf("link_record: tenant: empty: %w", ErrInvalidTenant)
	}
	if len(t) > maxTenantLen {
		return fmt.Errorf("link_record: tenant: length %d > %d: %w", len(t), maxTenantLen, ErrInvalidTenant)
	}
	if strings.ContainsRune(t, 0) {
		return fmt.Errorf("link_record: tenant: contains NUL: %w", ErrInvalidTenant)
	}
	return nil
}

func validateDerivedFrom(ids []ResultID) error {
	if len(ids) == 0 {
		return fmt.Errorf("link_record: derived_from: empty: %w", ErrInvalidResultID)
	}
	if len(ids) > MaxDerivedFromPerLink {
		return fmt.Errorf("link_record: derived_from: %d > %d: %w", len(ids), MaxDerivedFromPerLink, ErrTooManyDerivedFrom)
	}
	seen := make(map[ResultID]struct{}, len(ids))
	for i, id := range ids {
		if err := id.Validate(); err != nil {
			return fmt.Errorf("link_record: derived_from[%d]: %w", i, err)
		}
		if _, dup := seen[id]; dup {
			return fmt.Errorf("link_record: derived_from duplicate at index %d: %w", i, ErrInvalidResultID)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func validateRowHashes(hashes []string) error {
	if len(hashes) > MaxRowHashesPerLink {
		return fmt.Errorf("link_record: row_hashes: %d > %d: %w", len(hashes), MaxRowHashesPerLink, ErrInvalidRowHash)
	}
	for i, h := range hashes {
		if err := validateRowHash(h); err != nil {
			return fmt.Errorf("link_record: row_hashes[%d]: %w", i, err)
		}
	}
	return nil
}

func validateRowHash(s string) error {
	if len(s) != rowHashLen {
		return fmt.Errorf("length %d != %d: %w", len(s), rowHashLen, ErrInvalidRowHash)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		default:
			return fmt.Errorf("non-lowercase-hex at position %d: %w", i, ErrInvalidRowHash)
		}
	}
	return nil
}

func validateLinkField(name, v string) error {
	if v == "" {
		return fmt.Errorf("link_record: %s: empty: %w", name, ErrInvalidLinkField)
	}
	if len(v) > maxLinkFieldLen {
		return fmt.Errorf("link_record: %s: length %d > %d: %w", name, len(v), maxLinkFieldLen, ErrInvalidLinkField)
	}
	if strings.ContainsRune(v, 0) {
		return fmt.Errorf("link_record: %s: contains NUL: %w", name, ErrInvalidLinkField)
	}
	return nil
}

func validateTimestamp(ts time.Time) error {
	if ts.IsZero() {
		return fmt.Errorf("link_record: timestamp: zero: %w", ErrInvalidTimestamp)
	}
	if ts.Location() != time.UTC {
		return fmt.Errorf("link_record: timestamp: non-UTC location %q: %w", ts.Location().String(), ErrInvalidTimestamp)
	}
	now := nowFn().UTC()
	if delta := ts.Sub(now); delta > clockFutureSkew {
		return fmt.Errorf("link_record: timestamp: %s in future > %s skew: %w", delta, clockFutureSkew, ErrInvalidTimestamp)
	}
	if delta := now.Sub(ts); delta > clockMaxAge {
		return fmt.Errorf("link_record: timestamp: %s in past > %s max age: %w", delta, clockMaxAge, ErrInvalidTimestamp)
	}
	return nil
}

func IsAllowedOperation(v string) bool {
	_, ok := allowedOperationsSet[v]
	return ok
}

func AllowedOperations() []string {
	out := make([]string, len(allowedOperations))
	copy(out, allowedOperations)
	return out
}

func (r LinkRecord) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')

	type field struct {
		key   string
		value any
		omit  bool
	}
	fields := []field{
		{key: "link_id", value: r.LinkID},
		{key: "tenant", value: r.Tenant},
		{key: "mutation_result_id", value: string(r.MutationResultID)},
		{key: "derived_from", value: derivedFromStrings(r.DerivedFrom)},
		{key: "row_hashes", value: r.RowHashes, omit: len(r.RowHashes) == 0},
		{key: "source", value: r.Source},
		{key: "operation", value: r.Operation},
		{key: "target", value: r.Target},
		{key: "ts", value: r.Timestamp.Format(time.RFC3339Nano)},
	}

	first := true
	for _, f := range fields {
		if f.omit {
			continue
		}
		if !first {
			buf.WriteByte(',')
		}
		first = false
		keyBytes, err := json.Marshal(f.key)
		if err != nil {
			return nil, fmt.Errorf("link_record marshal: key %q: %w", f.key, err)
		}
		buf.Write(keyBytes)
		buf.WriteByte(':')
		valBytes, err := json.Marshal(f.value)
		if err != nil {
			return nil, fmt.Errorf("link_record marshal: value %q: %w", f.key, err)
		}
		buf.Write(valBytes)
	}

	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func derivedFromStrings(ids []ResultID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = string(id)
	}
	return out
}

type linkRecordWire struct {
	LinkID           string   `json:"link_id"`
	Tenant           string   `json:"tenant"`
	MutationResultID string   `json:"mutation_result_id"`
	DerivedFrom      []string `json:"derived_from"`
	RowHashes        []string `json:"row_hashes,omitempty"`
	Source           string   `json:"source"`
	Operation        string   `json:"operation"`
	Target           string   `json:"target"`
	Timestamp        string   `json:"ts"`
}

func UnmarshalLinkRecord(data []byte) (LinkRecord, error) {
	var wire linkRecordWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return LinkRecord{}, fmt.Errorf("link_record: unmarshal: %w", err)
	}
	ts, err := time.Parse(time.RFC3339Nano, wire.Timestamp)
	if err != nil {
		return LinkRecord{}, fmt.Errorf("link_record: ts: %v: %w", err, ErrInvalidTimestamp)
	}
	if ts.Location() != time.UTC {
		return LinkRecord{}, fmt.Errorf("link_record: ts: non-UTC timezone in wire format: %w", ErrInvalidTimestamp)
	}
	derived := make([]ResultID, len(wire.DerivedFrom))
	for i, s := range wire.DerivedFrom {
		derived[i] = ResultID(s)
	}
	in := LinkInput{
		LinkID:           wire.LinkID,
		Tenant:           wire.Tenant,
		MutationResultID: ResultID(wire.MutationResultID),
		DerivedFrom:      derived,
		RowHashes:        wire.RowHashes,
		Source:           wire.Source,
		Operation:        wire.Operation,
		Target:           wire.Target,
		Timestamp:        ts,
	}
	return BuildLinkRecord(in)
}
