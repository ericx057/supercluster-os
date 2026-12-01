// Query results arrive as paged {records,done,nextRecordsUrl} envelopes; the stream fetches the next
// page lazily and yields one record per Next so redaction sees a single row.

package salesforce

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

var _ core.Adapter = (*SalesforceAdapter)(nil)

type sfPage struct {
	Records        []json.RawMessage `json:"records"`
	Done           bool              `json:"done"`
	NextRecordsURL string            `json:"nextRecordsUrl"`
}

func (a *SalesforceAdapter) Stream(ctx context.Context, conn core.Connection, q core.Query) (core.ResultStream, error) {
	c, ok := conn.(*sfConnection)
	if !ok || c.closed.Load() {
		return nil, core.New(core.INVALID_QUERY, "salesforce_conn_invalid")
	}
	if err := ctx.Err(); err != nil {
		return nil, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	target := targetObject(c, q)
	directives, gateErr := a.readDirectives(ctx, policy.VerbRead, target)
	if gateErr != nil {
		return nil, gateErr
	}
	endpoint, err := a.queryURL(c, q)
	if err != nil {
		return nil, err
	}
	page, err := a.fetchPage(ctx, c, endpoint)
	if err != nil {
		return nil, err
	}
	stream := &sfStream{adapter: a, conn: c, records: page.Records, done: page.Done, nextRecordsPath: page.NextRecordsURL}
	planeStrips := policy.PlaneStrips(ctx, a.policyCaller, policy.Operation{Verb: policy.VerbRead, Source: a.policySource, Table: target})
	return base.GovernRows(stream, directives.RowFilter, directives.RedactColumns, planeStrips...)
}

func (a *SalesforceAdapter) fetchPage(ctx context.Context, c *sfConnection, urlStr string) (sfPage, error) {
	var page sfPage
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: urlStr}); cerr != nil {
		return page, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	if rerr != nil {
		return page, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Accept", "application/json")
	if aerr := c.auth.Apply(ctx, req); aerr != nil {
		return page, core.Wrap(core.PERMISSION_DENIED, aerr)
	}
	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return page, a.errs.FromTransport(err)
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyReadLimit))
		return page, a.errs.FromStatusWithBody(resp.StatusCode, body)
	}
	body, capErr := a.ResponseCap().Apply(resp)
	if capErr != nil {
		return page, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	raw := body.Bytes
	if body.Streamed {
		buf := new(bytes.Buffer)
		_, copyErr := io.Copy(buf, body.Stream)
		_ = body.Stream.Close()
		if copyErr != nil {
			return page, core.Wrap(core.RESULT_TOO_LARGE, copyErr)
		}
		raw = buf.Bytes()
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		return sfPage{}, core.New(core.INVALID_QUERY, "salesforce_query_decode")
	}
	return page, nil
}

type sfStream struct {
	adapter *SalesforceAdapter
	conn    *sfConnection

	mu              sync.Mutex
	records         []json.RawMessage
	nextIndex       int
	done            bool
	nextRecordsPath string
	err             error
	closed          bool

	// Columns come from the first record, not q.Projection: Salesforce returns canonical API-name casing.
	core.MapRow
}

var _ core.RowReader = (*sfStream)(nil)

func validNextRecordsPath(p string) bool {
	if !strings.HasPrefix(p, "/services/data/") || strings.Contains(p, "://") || strings.ContainsAny(p, "\\\x00") {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return false
		}
	}
	return true
}

func (s *sfStream) Next(ctx context.Context) bool {
	for {
		if err := ctx.Err(); err != nil {
			s.setErr(err)
			return false
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return false
		}
		if s.nextIndex < len(s.records) {
			rec := core.JSONRecord(s.records[s.nextIndex])
			delete(rec, "attributes") // per-record type/url metadata, not a field
			s.Set(rec)
			s.nextIndex++
			s.mu.Unlock()
			return true
		}
		if s.done || s.nextRecordsPath == "" {
			s.mu.Unlock()
			return false
		}
		if !validNextRecordsPath(s.nextRecordsPath) {
			s.mu.Unlock()
			s.setErr(core.New(core.INVALID_QUERY, "salesforce_invalid_next_records_url"))
			return false
		}
		nextURL := s.conn.cfg.InstanceURL + s.nextRecordsPath
		s.mu.Unlock()

		page, err := s.adapter.fetchPage(ctx, s.conn, nextURL)
		if err != nil {
			s.setErr(err)
			return false
		}
		s.mu.Lock()
		s.records, s.nextIndex, s.done, s.nextRecordsPath = page.Records, 0, page.Done, page.NextRecordsURL
		s.mu.Unlock()
	}
}

func (s *sfStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *sfStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *sfStream) setErr(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}
