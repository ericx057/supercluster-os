package audit

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

type FileSink struct {
	mu sync.Mutex
	f  *os.File
}

func NewFileSink(path string) (*FileSink, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("audit: open file sink %q: %w", path, err)
	}
	return &FileSink{f: f}, nil
}

func (s *FileSink) Append(_ context.Context, env Envelope) error {
	var body bytes.Buffer
	writeLenString(&body, env.Topic)
	writeLenString(&body, env.Tenant)
	writeLenBytes(&body, env.Payload)
	writeLenBytes(&body, env.WrappedDEK)
	var ts [8]byte
	binary.LittleEndian.PutUint64(ts[:], uint64(env.Timestamp.UnixNano()))
	body.Write(ts[:])
	writeLenString(&body, env.AgentID)
	writeLenString(&body, env.ParentWorkflow)
	writeLenBytes(&body, env.MAC)
	// Trailers are ordered link, lineage, owner; a later one forces the earlier ones so each frame has one encoding.
	owned := env.OwnerUserID != ""
	lineage := env.ParentAgentID != "" || env.RootAgentID != "" || owned
	if env.Writer != "" || lineage {
		writeLenString(&body, env.Writer)
		var seq [8]byte
		binary.LittleEndian.PutUint64(seq[:], env.Seq)
		body.Write(seq[:])
		writeLenBytes(&body, env.Prev)
	}
	if lineage {
		writeLenString(&body, env.ParentAgentID)
		writeLenString(&body, env.RootAgentID)
	}
	if owned {
		writeLenString(&body, env.OwnerUserID)
	}

	var rec bytes.Buffer
	writeLenBytes(&rec, body.Bytes())

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.f.Write(rec.Bytes()); err != nil {
		return fmt.Errorf("audit: file sink append: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("audit: file sink fsync: %w", err)
	}
	return nil
}

func (s *FileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}

func ReadAll(path string) ([]Envelope, error) {
	var out []Envelope
	err := EachRecord(path, func(env Envelope) bool {
		out = append(out, env)
		return true
	})
	return out, err
}

func EachRecord(path string, fn func(Envelope) bool) error {
	return eachRecordAt(path, 0, func(env Envelope, _ int64) bool { return fn(env) })
}

func eachRecordAt(path string, off int64, fn func(env Envelope, next int64) bool) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("audit: open %q: %w", path, err)
	}
	defer f.Close()
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		return fmt.Errorf("audit: seek %q: %w", path, err)
	}
	r := bufio.NewReader(f)
	for {
		blob, err := readLenBytes(r)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return fmt.Errorf("audit: read record: %w", err)
		}
		env, err := decodeRecord(blob)
		if err != nil {
			return err
		}
		off += lenPrefixBytes + int64(len(blob))
		if !fn(env, off) {
			return nil
		}
	}
}

func ByTenant(path, tenant string) ([]Envelope, error) {
	var out []Envelope
	err := EachByTenant(path, tenant, func(_ int, env Envelope) bool {
		out = append(out, env)
		return true
	})
	return out, err
}

func EachByTenant(path, tenant string, fn func(ordinal int, env Envelope) bool) error {
	ordinal := 0
	return EachRecord(path, func(env Envelope) bool {
		if env.Tenant != tenant {
			return true
		}
		keep := fn(ordinal, env)
		ordinal++
		return keep
	})
}

type FileOffsets struct {
	mu sync.Mutex
	m  map[fileResumeKey]fileOffset
}

type fileResumeKey struct {
	tenant  string
	ordinal int
}

type fileOffset struct {
	off int64
	fi  os.FileInfo
}

const maxFileOffsets = 1024

func EachByTenantFrom(path, tenant string, from int, offs *FileOffsets, fn func(ordinal int, env Envelope) bool) error {
	fi, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("audit: stat %q: %w", path, err)
	}
	ordinal, pos := 0, int64(0)
	if offs != nil {
		offs.mu.Lock()
		cached, ok := offs.m[fileResumeKey{tenant, from}]
		offs.mu.Unlock()
		sameUntruncatedFile := ok && os.SameFile(cached.fi, fi) && cached.off <= fi.Size()
		if sameUntruncatedFile {
			ordinal, pos = from, cached.off
		}
	}
	err = eachRecordAt(path, pos, func(env Envelope, next int64) bool {
		pos = next
		if env.Tenant != tenant {
			return true
		}
		ordinal++
		if ordinal <= from {
			return true
		}
		return fn(ordinal-1, env)
	})
	if err == nil && offs != nil && ordinal >= from {
		offs.mu.Lock()
		if offs.m == nil || len(offs.m) >= maxFileOffsets {
			offs.m = map[fileResumeKey]fileOffset{}
		}
		offs.m[fileResumeKey{tenant, ordinal}] = fileOffset{off: pos, fi: fi}
		offs.mu.Unlock()
	}
	return err
}

func decodeRecord(b []byte) (Envelope, error) {
	r := bytes.NewReader(b)
	topic, err := readLenString(r)
	if err != nil {
		return Envelope{}, err
	}
	tenant, err := readLenString(r)
	if err != nil {
		return Envelope{}, err
	}
	payload, err := readLenBytes(r)
	if err != nil {
		return Envelope{}, err
	}
	wrappedDEK, err := readLenBytes(r)
	if err != nil {
		return Envelope{}, err
	}
	var ts [8]byte
	if _, err := io.ReadFull(r, ts[:]); err != nil {
		return Envelope{}, fmt.Errorf("audit: read timestamp: %w", err)
	}
	agentID, err := readLenString(r)
	if err != nil {
		return Envelope{}, err
	}
	parent, err := readLenString(r)
	if err != nil {
		return Envelope{}, err
	}
	mac, err := readLenBytes(r)
	if err != nil {
		return Envelope{}, err
	}
	env := Envelope{
		Topic: topic, Tenant: tenant, Payload: payload, WrappedDEK: wrappedDEK,
		Timestamp:      time.Unix(0, int64(binary.LittleEndian.Uint64(ts[:]))).UTC(),
		AgentID:        agentID,
		ParentWorkflow: parent,
		MAC:            mac,
	}
	if r.Len() == 0 {
		return env, nil
	}
	if env.Writer, err = readLenString(r); err != nil {
		return Envelope{}, err
	}
	var seq [8]byte
	if _, err := io.ReadFull(r, seq[:]); err != nil {
		return Envelope{}, fmt.Errorf("audit: read seq: %w", err)
	}
	env.Seq = binary.LittleEndian.Uint64(seq[:])
	if env.Prev, err = readLenBytes(r); err != nil {
		return Envelope{}, err
	}
	if r.Len() == 0 {
		return env, nil
	}
	if env.ParentAgentID, err = readLenString(r); err != nil {
		return Envelope{}, err
	}
	if env.RootAgentID, err = readLenString(r); err != nil {
		return Envelope{}, err
	}
	if r.Len() == 0 {
		return env, nil
	}
	if env.OwnerUserID, err = readLenString(r); err != nil {
		return Envelope{}, err
	}
	// Trailing bytes would give one envelope many encodings that all verify.
	if r.Len() != 0 {
		return Envelope{}, fmt.Errorf("audit: %d unexpected bytes after the owner trailer", r.Len())
	}
	return env, nil
}

const (
	maxRecordBytes = 64 << 20
	lenPrefixBytes = 8
)

func readLenBytes(r io.Reader) ([]byte, error) {
	var prefix [lenPrefixBytes]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, fmt.Errorf("audit: read length prefix: %w", err)
	}
	n := binary.LittleEndian.Uint64(prefix[:])
	if n > maxRecordBytes {
		return nil, fmt.Errorf("audit: record length %d exceeds %d byte cap: %w", n, maxRecordBytes, io.ErrUnexpectedEOF)
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, fmt.Errorf("audit: read length-prefixed field: %w", err)
	}
	return b, nil
}

func readLenString(r io.Reader) (string, error) {
	b, err := readLenBytes(r)
	return string(b), err
}
