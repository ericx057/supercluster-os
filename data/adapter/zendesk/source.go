package zendesk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
)

const (
	ticketsPath      = "/api/v2/incremental/tickets.json"
	defaultSourceRPS = 10
)

type sourceOpts struct {
	driver         HttpDriver
	observer       base.Observer
	sandbox        base.Sandbox
	ts             TokenSource
	baseURL        string
	allowedHosts   []string
	allowPlaintext bool
	rps            int
}

type SourceOption func(*sourceOpts)

func WithSourceDriver(d HttpDriver) SourceOption { return func(o *sourceOpts) { o.driver = d } }
func WithSourceObserver(obs base.Observer) SourceOption {
	return func(o *sourceOpts) { o.observer = obs }
}
func WithSourceSandbox(sb base.Sandbox) SourceOption    { return func(o *sourceOpts) { o.sandbox = sb } }
func WithSourceTokenSource(ts TokenSource) SourceOption { return func(o *sourceOpts) { o.ts = ts } }
func WithAllowedHosts(h []string) SourceOption          { return func(o *sourceOpts) { o.allowedHosts = h } }
func WithAllowPlaintext(b bool) SourceOption            { return func(o *sourceOpts) { o.allowPlaintext = b } }

// Required: each Zendesk account has its own base URL, so there is no safe default.
func WithSourceBaseURL(u string) SourceOption {
	return func(o *sourceOpts) {
		if u != "" {
			o.baseURL = u
		}
	}
}

func WithSourceRateLimit(rps int) SourceOption {
	return func(o *sourceOpts) {
		if rps > 0 {
			o.rps = rps
		}
	}
}

type zendeskSource struct {
	*base.HttpAdapter
	auth    base.AuthStrategy
	baseURL string
}

// Without allowed hosts, the allowlist is derived from the base URL.
func NewSource(opts ...SourceOption) (*zendeskSource, error) {
	o := sourceOpts{rps: defaultSourceRPS}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("zendesk source: WithSourceDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("zendesk source: WithSourceObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("zendesk source: WithSourceSandbox is required")
	}
	if o.ts == nil {
		return nil, errors.New("zendesk source: WithSourceTokenSource is required")
	}
	if o.baseURL == "" {
		return nil, errors.New("zendesk source: WithSourceBaseURL is required")
	}
	baseAdapter, err := base.NewBaseAdapter("zendesk-source",
		base.WithObserver(o.observer), base.WithSandbox(o.sandbox))
	if err != nil {
		return nil, err
	}
	httpAdapter := base.NewHttpAdapter(baseAdapter, o.driver)
	if httpAdapter == nil {
		return nil, errors.New("zendesk source: NewHttpAdapter returned nil")
	}
	hosts := o.allowedHosts
	if len(hosts) == 0 {
		u, perr := url.Parse(o.baseURL)
		if perr != nil || u.Hostname() == "" {
			return nil, fmt.Errorf("zendesk source: cannot derive allowed host from base URL %q (set WithAllowedHosts)", o.baseURL)
		}
		hosts = []string{u.Hostname()}
	}
	allow, err := base.NewAllowListWith(hosts, o.allowPlaintext)
	if err != nil {
		return nil, err
	}
	// Refuse redirects so a MITM cannot bounce the request to another host.
	redirect := base.NewRedirectPolicy(false, nil, 0, allow)
	rateLimit := base.NewRateLimit(o.rps, o.rps, nil)
	httpAdapter.Reconfigure(
		base.WithHttpAllowList(allow),
		base.WithHttpRedirect(redirect),
		base.WithHttpRateLimit(rateLimit),
	)
	return &zendeskSource{
		HttpAdapter: httpAdapter,
		auth:        tokenSourceStrategy{ts: o.ts},
		baseURL:     o.baseURL,
	}, nil
}

func (s *zendeskSource) PrimaryKey() []string { return []string{"id"} }

type incrementalResponse struct {
	Tickets     []map[string]any `json:"tickets"`
	EndTime     int64            `json:"end_time"`
	EndOfStream bool             `json:"end_of_stream"`
}

// Cursor is a unix-seconds start_time (empty means full backfill); next is the response's end_time.
// One window per Pull: Zendesk caps a window at 1000 tickets.
func (s *zendeskSource) Pull(ctx context.Context, cursor string) ([]ingest.Record, string, error) {
	start := "0"
	if cursor != "" {
		start = cursor
	}
	resp, err := s.fetch(ctx, start)
	if err != nil {
		return nil, "", err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, "", core.New(core.SOURCE_UNAVAILABLE,
			fmt.Sprintf("zendesk_incremental_status_%d", resp.StatusCode))
	}
	var out incrementalResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&out); err != nil {
		return nil, "", fmt.Errorf("zendesk decode incremental tickets: %w", err)
	}
	recs := make([]ingest.Record, 0, len(out.Tickets))
	for _, tkt := range out.Tickets {
		recs = append(recs, ticketToRecord(tkt))
	}
	nextCursor := cursor
	if out.EndTime > 0 {
		nextCursor = strconv.FormatInt(out.EndTime, 10)
	} else if nextCursor == "" {
		nextCursor = "0"
	}
	return recs, nextCursor, nil
}

// Gate returns a typed *core.Error; checking it explicitly avoids boxing nil into a non-nil error.
func (s *zendeskSource) fetch(ctx context.Context, startTime string) (*http.Response, error) {
	u := s.baseURL + ticketsPath + "?start_time=" + url.QueryEscape(startTime)
	if gerr := s.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: u}); gerr != nil {
		return nil, gerr
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	if err := s.auth.Apply(ctx, req); err != nil {
		return nil, err
	}
	return s.runWithRetry(ctx, req)
}

func ticketToRecord(t map[string]any) ingest.Record {
	return ingest.Record{
		"id": t["id"], "subject": t["subject"], "status": t["status"],
		"priority": t["priority"], "updated_at": t["updated_at"],
	}
}

var _ ingest.Source = (*zendeskSource)(nil)
