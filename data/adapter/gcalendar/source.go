package gcalendar

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
)

const (
	defaultGoogleBaseURL = "https://www.googleapis.com"
	defaultSourceRPS     = 10
)

type sourceOpts struct {
	driver         HttpDriver
	observer       base.Observer
	sandbox        base.Sandbox
	ts             TokenSource
	calendarID     string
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
func WithCalendarID(id string) SourceOption             { return func(o *sourceOpts) { o.calendarID = id } }
func WithAllowedHosts(h []string) SourceOption          { return func(o *sourceOpts) { o.allowedHosts = h } }
func WithAllowPlaintext(b bool) SourceOption            { return func(o *sourceOpts) { o.allowPlaintext = b } }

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

type gcalSource struct {
	*base.HttpAdapter
	auth       base.AuthStrategy
	calendarID string
	baseURL    string
}

func NewSource(opts ...SourceOption) (*gcalSource, error) {
	o := sourceOpts{baseURL: defaultGoogleBaseURL, rps: defaultSourceRPS}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("gcalendar source: WithSourceDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("gcalendar source: WithSourceObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("gcalendar source: WithSourceSandbox is required")
	}
	if o.ts == nil {
		return nil, errors.New("gcalendar source: WithSourceTokenSource is required")
	}
	if o.calendarID == "" {
		return nil, errors.New("gcalendar source: WithCalendarID is required")
	}
	baseAdapter, err := base.NewBaseAdapter("gcalendar-source",
		base.WithObserver(o.observer), base.WithSandbox(o.sandbox))
	if err != nil {
		return nil, err
	}
	httpAdapter := base.NewHttpAdapter(baseAdapter, o.driver)
	if httpAdapter == nil {
		return nil, errors.New("gcalendar source: NewHttpAdapter returned nil")
	}
	hosts := o.allowedHosts
	if len(hosts) == 0 {
		hosts = []string{"www.googleapis.com"}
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
	return &gcalSource{
		HttpAdapter: httpAdapter,
		auth:        tokenSourceStrategy{ts: o.ts},
		calendarID:  o.calendarID,
		baseURL:     o.baseURL,
	}, nil
}

func (s *gcalSource) PrimaryKey() []string { return []string{"id"} }

type eventsListResponse struct {
	Items         []map[string]any `json:"items"`
	NextSyncToken string           `json:"nextSyncToken"`
}

// Cursor is a Calendar syncToken. On 410 GONE it re-requests a full list, so the Ingestor never sees a resync error.
// One page per Pull: pageToken pagination is not followed.
func (s *gcalSource) Pull(ctx context.Context, cursor string) ([]ingest.Record, string, error) {
	resp, err := s.fetch(ctx, cursor)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode == http.StatusGone && cursor != "" {
		drainAndClose(resp.Body)
		resp, err = s.fetch(ctx, "")
		if err != nil {
			return nil, "", err
		}
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, "", core.New(core.SOURCE_UNAVAILABLE,
			fmt.Sprintf("gcalendar_events_list_status_%d", resp.StatusCode))
	}
	var out eventsListResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&out); err != nil {
		return nil, "", fmt.Errorf("gcalendar decode events.list: %w", err)
	}
	recs := make([]ingest.Record, 0, len(out.Items))
	for _, event := range out.Items {
		recs = append(recs, eventToRecord(event))
	}
	return recs, out.NextSyncToken, nil
}

// Gate returns a typed *core.Error; checking it explicitly avoids boxing nil into a non-nil error.
func (s *gcalSource) fetch(ctx context.Context, syncToken string) (*http.Response, error) {
	u := s.baseURL + "/calendar/v3/calendars/" + url.PathEscape(s.calendarID) + "/events"
	if syncToken != "" {
		u += "?syncToken=" + url.QueryEscape(syncToken)
	}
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

func eventToRecord(event map[string]any) ingest.Record {
	record := ingest.Record{"id": event["id"], "summary": event["summary"], "status": event["status"]}
	if start, ok := event["start"].(map[string]any); ok {
		record["start_time"] = start["dateTime"]
	}
	if end, ok := event["end"].(map[string]any); ok {
		record["end_time"] = end["dateTime"]
	}
	if u, ok := event["updated"]; ok {
		record["updated"] = u
	}
	return record
}

var _ ingest.Source = (*gcalSource)(nil)
