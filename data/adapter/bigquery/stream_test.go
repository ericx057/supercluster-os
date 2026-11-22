package bigquery_test

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestBQStreamImplementsRowReader(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	drv := readyDriver()
	drv.fetchChunk = base.Chunk{
		Columns: []string{"id", "score", "name", "active", "created", "note"},
		Rows: []core.Row{
			{Values: []any{int64(1), 1.5, "a", true, ts, nil}},
			{Values: []any{int64(2), 2.5, "b", false, ts, "x"}},
		},
		Done: true,
	}
	a := makeTestAdapter(t, drv)
	conn := bqConnectAndGet(t, a)

	s, err := a.Stream(context.Background(), conn, core.Query{Target: "accounts"})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = s.Close() }()
	rr, ok := s.(core.RowReader)
	if !ok {
		t.Fatalf("stream %T does not implement core.RowReader", s)
	}
	var rows [][]any
	for s.Next(context.Background()) {
		if !reflect.DeepEqual(rr.Columns(), drv.fetchChunk.Columns) {
			t.Fatalf("Columns = %v", rr.Columns())
		}
		rows = append(rows, append([]any(nil), rr.Row()...))
	}
	if err := s.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	want := [][]any{{int64(1), 1.5, "a", true, ts, nil}, {int64(2), 2.5, "b", false, ts, "x"}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("rows = %#v, want %#v", rows, want)
	}
}

func TestBQStreamPushesRowFilterIntoSQL(t *testing.T) {
	t.Parallel()
	svc := bqBuildService(t, bqDirRowFilterYAML)
	drv := readyDriver()
	drv.fetchChunk = base.Chunk{Done: true}
	rec := newPolicyGateRecordingDriver(drv)
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
	conn := bqConnectAndGet(t, a)

	s, err := a.Stream(context.Background(), conn, core.Query{Target: "accounts", Projection: []string{"name"}})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	_ = s.Close()
	subs := rec.submits()
	if len(subs) != 1 {
		t.Fatalf("SubmitJob calls = %d, want 1", len(subs))
	}
	if !strings.Contains(subs[0].SQL, "WHERE `tenant_id` = ?") {
		t.Errorf("SQL = %q, want the row_filter predicate", subs[0].SQL)
	}
	if len(subs[0].Parameters) != 1 || subs[0].Parameters[0].Value != "acme" {
		t.Errorf("Parameters = %#v, want [acme]", subs[0].Parameters)
	}
}

func TestBQStreamRefusesRedactedPathUnderStruct(t *testing.T) {
	t.Parallel()
	svc := bqBuildService(t, strings.Replace(bqDirRedactYAML, "[pii_ssn]", "[payload.ssn]", 1))
	drv := readyDriver()
	drv.fetchChunk = base.Chunk{Columns: []string{"id", "PAYLOAD"}, Rows: []core.Row{{Values: []any{int64(1), `{"ssn":"123"}`}}}, Done: true}
	a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), newPolicyGateRecordingDriver(drv))
	conn := bqConnectAndGet(t, a)
	s, err := a.Stream(context.Background(), conn, core.Query{Target: "accounts"})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer func() { _ = s.Close() }()
	for s.Next(context.Background()) {
		t.Fatalf("row leaked: %v", s.(core.RowReader).Row())
	}
	if ce, ok := s.Err().(*core.Error); !ok || ce.Code != core.FEATURE_DISABLED {
		t.Fatalf("err = %v, want FEATURE_DISABLED", s.Err())
	}
}

func TestBQStreamDropsRedactedColumn(t *testing.T) {
	t.Parallel()
	for name, proj := range map[string][]string{"projected": {"id", "pii_ssn"}, "select_all": nil} {
		t.Run(name, func(t *testing.T) {
			svc := bqBuildService(t, bqDirRedactYAML)
			drv := readyDriver()
			drv.fetchChunk = base.Chunk{Columns: []string{"id", "pii_ssn", "PII_SSN"}, Rows: []core.Row{{Values: []any{int64(1), "123", "456"}}}, Done: true}
			rec := newPolicyGateRecordingDriver(drv)
			a := bqMakeAdapterWithGate(t, svc, bqFinanceCaller(), rec)
			conn := bqConnectAndGet(t, a)
			s, err := a.Stream(context.Background(), conn, core.Query{Target: "accounts", Projection: proj})
			if err != nil {
				t.Fatalf("Stream: %v", err)
			}
			defer func() { _ = s.Close() }()
			rr := s.(core.RowReader)
			n := 0
			for s.Next(context.Background()) {
				n++
				if !reflect.DeepEqual(rr.Columns(), []string{"id"}) || !reflect.DeepEqual(rr.Row(), []any{int64(1)}) {
					t.Fatalf("row %v %v, want only id", rr.Columns(), rr.Row())
				}
			}
			if err := s.Err(); err != nil || n != 1 {
				t.Fatalf("rows = %d err = %v", n, err)
			}
			if subs := rec.submits(); len(subs) != 1 || strings.Contains(strings.ToLower(subs[0].SQL), "ssn") {
				t.Fatalf("SQL selects the excluded column: %+v", subs)
			}
		})
	}
}
