package gmeet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/connector/ingest"
)

const (
	defaultMeetBaseURL     = "https://meet.googleapis.com"
	defaultMeetHost        = "meet.googleapis.com"
	defaultSourceRPS       = 10
	defaultReconcileWindow = 2 * time.Hour
	conferenceRecordsPath  = "/v2/conferenceRecords"
)

type sourceOpts struct {
	driver          HttpDriver
	observer        base.Observer
	sandbox         base.Sandbox
	ts              TokenSource
	baseURL         string
	allowedHosts    []string
	allowPlaintext  bool
	rps             int
	reconcileWindow time.Duration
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

// Default 2h, above the observed 45-60min p99 transcript-generation latency.
func WithReconcileWindow(d time.Duration) SourceOption {
	return func(o *sourceOpts) {
		if d > 0 {
			o.reconcileWindow = d
		}
	}
}

type gmeetSource struct {
	*base.HttpAdapter
	auth            base.AuthStrategy
	baseURL         string
	reconcileWindow time.Duration
}

func NewSource(opts ...SourceOption) (*gmeetSource, error) {
	o := sourceOpts{baseURL: defaultMeetBaseURL, rps: defaultSourceRPS, reconcileWindow: defaultReconcileWindow}
	for _, opt := range opts {
		opt(&o)
	}
	if o.driver == nil {
		return nil, errors.New("gmeet source: WithSourceDriver is required")
	}
	if o.observer == nil {
		return nil, errors.New("gmeet source: WithSourceObserver is required")
	}
	if o.sandbox == nil {
		return nil, errors.New("gmeet source: WithSourceSandbox is required")
	}
	if o.ts == nil {
		return nil, errors.New("gmeet source: WithSourceTokenSource is required")
	}
	baseAdapter, err := base.NewBaseAdapter("gmeet-source",
		base.WithObserver(o.observer), base.WithSandbox(o.sandbox))
	if err != nil {
		return nil, err
	}
	httpAdapter := base.NewHttpAdapter(baseAdapter, o.driver)
	if httpAdapter == nil {
		return nil, errors.New("gmeet source: NewHttpAdapter returned nil")
	}
	hosts := o.allowedHosts
	if len(hosts) == 0 {
		hosts = []string{defaultMeetHost}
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
	return &gmeetSource{
		HttpAdapter:     httpAdapter,
		auth:            tokenSourceStrategy{ts: o.ts},
		baseURL:         o.baseURL,
		reconcileWindow: o.reconcileWindow,
	}, nil
}

func (s *gmeetSource) PrimaryKey() []string { return []string{"id"} }

type conferenceRecord struct {
	Name    string `json:"name"`
	EndTime string `json:"endTime"`
}
type listRecordsResponse struct {
	ConferenceRecords []conferenceRecord `json:"conferenceRecords"`
}
type transcript struct {
	Name string `json:"name"`
}
type listTranscriptsResponse struct {
	Transcripts []transcript `json:"transcripts"`
}
type transcriptEntry struct {
	Name         string `json:"name"`
	Participant  string `json:"participant"`
	Text         string `json:"text"`
	LanguageCode string `json:"languageCode"`
	StartTime    string `json:"startTime"`
	EndTime      string `json:"endTime"`
}
type listEntriesResponse struct {
	TranscriptEntries []transcriptEntry `json:"transcriptEntries"`
}

// Cursor is an RFC3339 watermark on conferenceRecord endTime. Each Pull re-scans from cursor minus reconcileWindow
// because transcripts appear up to an hour after a meeting ends; entries upsert by resource name.
// One page per list level: nextPageToken pagination is not followed.
func (s *gmeetSource) Pull(ctx context.Context, cursor string) ([]ingest.Record, string, error) {
	scanFrom := time.Time{}
	maxEnd := time.Time{}
	if cursor != "" {
		watermark, err := time.Parse(time.RFC3339, cursor)
		if err != nil {
			return nil, "", fmt.Errorf("gmeet parse cursor %q: %w", cursor, err)
		}
		scanFrom = watermark.Add(-s.reconcileWindow)
		maxEnd = watermark
	}
	records, err := s.listRecords(ctx, scanFrom)
	if err != nil {
		return nil, "", err
	}
	var recs []ingest.Record
	for _, record := range records {
		if ended, perr := time.Parse(time.RFC3339, record.EndTime); perr == nil && ended.After(maxEnd) {
			maxEnd = ended
		}
		transcripts, err := s.listTranscripts(ctx, record.Name)
		if err != nil {
			return nil, "", err
		}
		for _, tr := range transcripts {
			entries, err := s.listEntries(ctx, tr.Name)
			if err != nil {
				return nil, "", err
			}
			for _, e := range entries {
				recs = append(recs, entryToRecord(record, tr, e))
			}
		}
	}
	next := cursor
	if !maxEnd.IsZero() {
		next = maxEnd.UTC().Format(time.RFC3339)
	}
	return recs, next, nil
}

func (s *gmeetSource) listRecords(ctx context.Context, scanFrom time.Time) ([]conferenceRecord, error) {
	u := s.baseURL + conferenceRecordsPath
	if !scanFrom.IsZero() {
		u += "?filter=" + url.QueryEscape(`end_time>="`+scanFrom.UTC().Format(time.RFC3339)+`"`)
	}
	var out listRecordsResponse
	if err := s.getJSON(ctx, u, &out); err != nil {
		return nil, err
	}
	return out.ConferenceRecords, nil
}

func validResourcePath(name string) bool {
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "://") || strings.ContainsAny(name, "?#\\\x00") {
		return false
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func (s *gmeetSource) listTranscripts(ctx context.Context, recordName string) ([]transcript, error) {
	if !validResourcePath(recordName) {
		return nil, core.New(core.INVALID_QUERY, "gmeet_invalid_record_name")
	}
	var out listTranscriptsResponse
	if err := s.getJSON(ctx, s.baseURL+"/v2/"+recordName+"/transcripts", &out); err != nil {
		return nil, err
	}
	return out.Transcripts, nil
}

func (s *gmeetSource) listEntries(ctx context.Context, transcriptName string) ([]transcriptEntry, error) {
	if !validResourcePath(transcriptName) {
		return nil, core.New(core.INVALID_QUERY, "gmeet_invalid_transcript_name")
	}
	var out listEntriesResponse
	if err := s.getJSON(ctx, s.baseURL+"/v2/"+transcriptName+"/entries", &out); err != nil {
		return nil, err
	}
	return out.TranscriptEntries, nil
}

// Gate returns a typed *core.Error; checking it explicitly avoids boxing nil into a non-nil error.
func (s *gmeetSource) getJSON(ctx context.Context, u string, dst any) error {
	if gerr := s.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: u}); gerr != nil {
		return gerr
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	if err := s.auth.Apply(ctx, req); err != nil {
		return err
	}
	resp, err := s.runWithRetry(ctx, req)
	if err != nil {
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return core.New(core.SOURCE_UNAVAILABLE, fmt.Sprintf("gmeet_status_%d", resp.StatusCode))
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(dst); err != nil {
		return fmt.Errorf("gmeet decode %s: %w", u, err)
	}
	return nil
}

func entryToRecord(cr conferenceRecord, tr transcript, e transcriptEntry) ingest.Record {
	return ingest.Record{
		"id": e.Name, "conference_record": cr.Name, "transcript": tr.Name,
		"participant": e.Participant, "text": e.Text, "language_code": e.LanguageCode,
		"start_time": e.StartTime, "end_time": e.EndTime, "meeting_end_time": cr.EndTime,
	}
}

var _ ingest.Source = (*gmeetSource)(nil)
