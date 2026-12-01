package parcel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Accesses encode as a sorted, deduplicated set so grant order never changes the sealed bytes.
func (p Parcel) Canonical() ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	writeInt64(&buf, int64(p.V))
	writeLenString(&buf, p.Tenant)
	writeLenString(&buf, p.Bearer)
	writeLenString(&buf, p.Redeemer)
	writeLenString(&buf, p.Workflow)

	if err := writeAccessSet(&buf, p.Accesses); err != nil {
		return nil, err
	}

	// Unsorted is safe only while Validate caps Links at one; lifting the cap requires sort+dedupe.
	writeLinks(&buf, p.Links)

	writeInt64(&buf, int64(p.Hop))
	writeTime(&buf, p.Exp)

	return buf.Bytes(), nil
}

const authorizationDomainTag = "parcel-authorization-v1"

// Omits the holder fields (Bearer, Redeemer, Workflow, Hop) behind its own domain tag,
// so every handoff of one Issue encodes identically.
func (p Parcel) authorizationCanonical() ([]byte, error) {
	var buf bytes.Buffer
	writeLenString(&buf, authorizationDomainTag)
	writeInt64(&buf, int64(p.V))
	writeLenString(&buf, p.Tenant)

	if err := writeAccessSet(&buf, p.Accesses); err != nil {
		return nil, err
	}

	writeLinks(&buf, p.Links)

	writeTime(&buf, p.Exp)
	return buf.Bytes(), nil
}

func writeAccessSet(buf *bytes.Buffer, accesses AccessSet) error {
	keys := make([][]byte, len(accesses))
	for i, a := range accesses {
		k, err := a.canonical()
		if err != nil {
			return err
		}
		keys[i] = k
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})

	deduped := make([][]byte, 0, len(keys))
	for i, k := range keys {
		if i > 0 && bytes.Equal(k, keys[i-1]) {
			continue
		}
		deduped = append(deduped, k)
	}

	writeInt64(buf, int64(len(deduped)))
	for _, k := range deduped {
		writeLenBytes(buf, k)
	}
	return nil
}

func writeLinks(buf *bytes.Buffer, links []Link) {
	writeInt64(buf, int64(len(links)))
	for _, l := range links {
		writeLenString(buf, l.Name)
		writeLenString(buf, l.LeftSource)
		writeLenString(buf, l.LeftField)
		writeLenString(buf, l.RightSource)
		writeLenString(buf, l.RightField)
	}
}

func (a Access) canonical() ([]byte, error) {
	var buf bytes.Buffer
	writeLenString(&buf, a.Source)
	writeLenString(&buf, a.Schema)
	writeLenString(&buf, a.Table)

	writeInt64(&buf, int64(len(a.Columns)))
	for _, c := range a.Columns {
		writeLenString(&buf, c)
	}

	if err := writeFilterDoc(&buf, a.Filter); err != nil {
		return nil, err
	}

	writeInt64(&buf, int64(len(a.Residual)))
	for _, r := range a.Residual {
		if err := writeFilterNode(&buf, r); err != nil {
			return nil, err
		}
	}

	writeInt64(&buf, int64(a.Limit))
	return buf.Bytes(), nil
}

func writeFilterDoc(buf *bytes.Buffer, d core.FilterDoc) error {
	return writeFilterNode(buf, d.Root)
}

func writeFilterNode(buf *bytes.Buffer, n core.FilterNode) error {
	writeInt64(buf, int64(n.Op))
	writeLenString(buf, n.Field)

	writeInt64(buf, int64(len(n.Values)))
	for _, v := range n.Values {
		if err := writeFilterValue(buf, v); err != nil {
			return err
		}
	}

	writeInt64(buf, int64(len(n.Children)))
	for _, c := range n.Children {
		if err := writeFilterNode(buf, c); err != nil {
			return err
		}
	}
	return nil
}

func writeFilterValue(buf *bytes.Buffer, v core.FilterValue) error {
	writeInt64(buf, int64(v.Kind()))

	raw, ok := core.UnwrapPlaintext(v)
	if !ok {
		return nil
	}
	switch val := raw.(type) {
	case nil:
		return nil
	case string:
		writeLenString(buf, val)
	case int64:
		writeInt64(buf, val)
	case float64:
		writeUint64(buf, math.Float64bits(val))
	case bool:
		if val {
			_ = buf.WriteByte(1)
		} else {
			_ = buf.WriteByte(0)
		}
	case []byte:
		writeLenBytes(buf, val)
	case time.Time:
		writeTime(buf, val)
	default:
		return fmt.Errorf("parcel: unsupported filter value kind %v", v.Kind())
	}
	return nil
}

const uint64Bytes = 8

func writeUint64(buf *bytes.Buffer, n uint64) {
	var b [uint64Bytes]byte
	binary.BigEndian.PutUint64(b[:], n)
	_, _ = buf.Write(b[:])
}

func writeInt64(buf *bytes.Buffer, n int64) {
	writeUint64(buf, uint64(n))
}

func writeLenString(buf *bytes.Buffer, s string) {
	writeUint64(buf, uint64(len(s)))
	_, _ = buf.WriteString(s)
}

func writeLenBytes(buf *bytes.Buffer, b []byte) {
	writeUint64(buf, uint64(len(b)))
	_, _ = buf.Write(b)
}

// Unix seconds plus nanoseconds, not UnixNano, which wraps and would let two distant instants collide.
func writeTime(buf *bytes.Buffer, t time.Time) {
	u := t.UTC()
	writeInt64(buf, u.Unix())
	writeInt64(buf, int64(u.Nanosecond()))
}

var (
	ErrTruncated          = errors.New("parcel: truncated canonical encoding")
	ErrMalformedCanonical = errors.New("parcel: malformed canonical encoding")
	ErrTrailingBytes      = errors.New("parcel: trailing bytes after canonical encoding")
)

// Decode parses untrusted bytes: every length is bounds-checked before use and no
// claimed count drives an allocation. It does not run Validate.
func Decode(canonical []byte) (Parcel, error) {
	d := &decoder{buf: canonical}

	v, err := d.readInt64()
	if err != nil {
		return Parcel{}, err
	}
	tenant, err := d.readString()
	if err != nil {
		return Parcel{}, err
	}
	bearer, err := d.readString()
	if err != nil {
		return Parcel{}, err
	}
	redeemer, err := d.readString()
	if err != nil {
		return Parcel{}, err
	}
	workflow, err := d.readString()
	if err != nil {
		return Parcel{}, err
	}

	accessCount, err := d.readCount()
	if err != nil {
		return Parcel{}, err
	}
	var accesses AccessSet
	for i := int64(0); i < accessCount; i++ {
		blob, err := d.readBytes()
		if err != nil {
			return Parcel{}, err
		}
		a, err := decodeAccess(blob)
		if err != nil {
			return Parcel{}, err
		}
		accesses = append(accesses, a)
	}

	linkCount, err := d.readCount()
	if err != nil {
		return Parcel{}, err
	}
	var links []Link
	for i := int64(0); i < linkCount; i++ {
		var l Link
		for _, field := range []*string{&l.Name, &l.LeftSource, &l.LeftField, &l.RightSource, &l.RightField} {
			s, ferr := d.readString()
			if ferr != nil {
				return Parcel{}, ferr
			}
			*field = s
		}
		links = append(links, l)
	}

	hop, err := d.readInt64()
	if err != nil {
		return Parcel{}, err
	}
	exp, err := d.readTime()
	if err != nil {
		return Parcel{}, err
	}

	if d.remaining() != 0 {
		return Parcel{}, ErrTrailingBytes
	}

	return Parcel{
		V:        int(v),
		Tenant:   tenant,
		Bearer:   bearer,
		Redeemer: redeemer,
		Workflow: workflow,
		Accesses: accesses,
		Links:    links,
		Hop:      int(hop),
		Exp:      exp,
	}, nil
}

func decodeAccess(blob []byte) (Access, error) {
	d := &decoder{buf: blob}

	source, err := d.readString()
	if err != nil {
		return Access{}, err
	}
	schema, err := d.readString()
	if err != nil {
		return Access{}, err
	}
	table, err := d.readString()
	if err != nil {
		return Access{}, err
	}

	colCount, err := d.readCount()
	if err != nil {
		return Access{}, err
	}
	var columns []string
	for i := int64(0); i < colCount; i++ {
		c, err := d.readString()
		if err != nil {
			return Access{}, err
		}
		columns = append(columns, c)
	}

	root, err := decodeFilterNode(d)
	if err != nil {
		return Access{}, err
	}

	residualCount, err := d.readCount()
	if err != nil {
		return Access{}, err
	}
	var residual []core.FilterNode
	for i := int64(0); i < residualCount; i++ {
		n, err := decodeFilterNode(d)
		if err != nil {
			return Access{}, err
		}
		residual = append(residual, n)
	}

	limit, err := d.readInt64()
	if err != nil {
		return Access{}, err
	}

	if d.remaining() != 0 {
		return Access{}, ErrTrailingBytes
	}

	return Access{
		Source:   source,
		Schema:   schema,
		Table:    table,
		Columns:  columns,
		Filter:   core.FilterDoc{Root: root},
		Residual: residual,
		Limit:    int(limit),
	}, nil
}

const maxFilterDepth = 64

func decodeFilterNode(d *decoder) (core.FilterNode, error) {
	return decodeFilterNodeDepth(d, 0)
}

func decodeFilterNodeDepth(d *decoder, depth int) (core.FilterNode, error) {
	if depth > maxFilterDepth {
		return core.FilterNode{}, errors.New("parcel: filter depth exceeded")
	}
	op, err := d.readInt64()
	if err != nil {
		return core.FilterNode{}, err
	}
	field, err := d.readString()
	if err != nil {
		return core.FilterNode{}, err
	}

	valCount, err := d.readCount()
	if err != nil {
		return core.FilterNode{}, err
	}
	var values []core.FilterValue
	for i := int64(0); i < valCount; i++ {
		fv, err := decodeFilterValue(d)
		if err != nil {
			return core.FilterNode{}, err
		}
		values = append(values, fv)
	}

	childCount, err := d.readCount()
	if err != nil {
		return core.FilterNode{}, err
	}
	var children []core.FilterNode
	for i := int64(0); i < childCount; i++ {
		c, err := decodeFilterNodeDepth(d, depth+1)
		if err != nil {
			return core.FilterNode{}, err
		}
		children = append(children, c)
	}

	return core.FilterNode{Op: core.FilterOp(op), Field: field, Values: values, Children: children}, nil
}

func decodeFilterValue(d *decoder) (core.FilterValue, error) {
	kind, err := d.readInt64()
	if err != nil {
		return core.FilterValue{}, err
	}
	switch core.FilterKind(kind) {
	case core.FilterKindUnspecified:
		return core.FilterValue{}, nil
	case core.FilterKindNull:
		return core.NewNullFilterValue(), nil
	case core.FilterKindString:
		s, err := d.readString()
		if err != nil {
			return core.FilterValue{}, err
		}
		return core.NewStringFilterValue(s), nil
	case core.FilterKindInt64:
		n, err := d.readInt64()
		if err != nil {
			return core.FilterValue{}, err
		}
		return core.NewInt64FilterValue(n), nil
	case core.FilterKindFloat64:
		bits, err := d.readUint64()
		if err != nil {
			return core.FilterValue{}, err
		}
		return core.NewFloat64FilterValue(math.Float64frombits(bits)), nil
	case core.FilterKindBool:
		b, err := d.readByte()
		if err != nil {
			return core.FilterValue{}, err
		}
		if b != 0 && b != 1 {
			return core.FilterValue{}, ErrMalformedCanonical
		}
		return core.NewBoolFilterValue(b == 1), nil
	case core.FilterKindBytes:
		b, err := d.readBytes()
		if err != nil {
			return core.FilterValue{}, err
		}
		return core.NewBytesFilterValue(b), nil
	case core.FilterKindTime:
		t, err := d.readTime()
		if err != nil {
			return core.FilterValue{}, err
		}
		return core.NewTimeFilterValue(t), nil
	default:
		return core.FilterValue{}, ErrMalformedCanonical
	}
}

type decoder struct {
	buf []byte
	pos int
}

func (d *decoder) remaining() int { return len(d.buf) - d.pos }

func (d *decoder) readUint64() (uint64, error) {
	if d.remaining() < uint64Bytes {
		return 0, ErrTruncated
	}
	v := binary.BigEndian.Uint64(d.buf[d.pos : d.pos+uint64Bytes])
	d.pos += uint64Bytes
	return v, nil
}

func (d *decoder) readInt64() (int64, error) {
	v, err := d.readUint64()
	if err != nil {
		return 0, err
	}
	return int64(v), nil
}

func (d *decoder) readCount() (int64, error) {
	n, err := d.readInt64()
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, ErrMalformedCanonical
	}
	return n, nil
}

func (d *decoder) readByte() (byte, error) {
	if d.remaining() < 1 {
		return 0, ErrTruncated
	}
	b := d.buf[d.pos]
	d.pos++
	return b, nil
}

func (d *decoder) readString() (string, error) {
	n, err := d.readUint64()
	if err != nil {
		return "", err
	}
	if n > uint64(d.remaining()) {
		return "", ErrTruncated
	}
	s := string(d.buf[d.pos : d.pos+int(n)])
	d.pos += int(n)
	return s, nil
}

func (d *decoder) readBytes() ([]byte, error) {
	n, err := d.readUint64()
	if err != nil {
		return nil, err
	}
	if n > uint64(d.remaining()) {
		return nil, ErrTruncated
	}
	b := make([]byte, n)
	copy(b, d.buf[d.pos:d.pos+int(n)])
	d.pos += int(n)
	return b, nil
}

func (d *decoder) readTime() (time.Time, error) {
	sec, err := d.readInt64()
	if err != nil {
		return time.Time{}, err
	}
	nsec, err := d.readInt64()
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(sec, nsec).UTC(), nil
}
