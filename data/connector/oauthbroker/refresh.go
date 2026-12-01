package oauthbroker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

const maxOAuthBodyBytes = 64 << 10

const defaultTokenLifetimeSeconds = 3600

// Every error is PERMISSION_DENIED and carries no token material.
func refresh(ctx context.Context, doer HTTPDoer, cfg ProviderConfig, refreshTok string, now time.Time) (Token, error) {
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refreshTok},
		"client_id":     {cfg.ClientID},
		"client_secret": {cfg.ClientSecret},
	}.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.TokenURL, strings.NewReader(form))
	if err != nil {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh request build failed")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := doer.Do(req)
	if err != nil {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh transport failed")
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthBodyBytes+1))
	if err != nil {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh body read failed")
	}
	if int64(len(body)) > maxOAuthBodyBytes {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh body too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh failed")
	}

	var parsed struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
		Scope        string `json:"scope"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh decode failed")
	}
	if parsed.AccessToken == "" {
		return Token{}, core.New(core.PERMISSION_DENIED, "oauth refresh missing access_token")
	}

	const maxTokenLifetimeSeconds = 365 * 24 * 3600
	expiresIn := parsed.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = defaultTokenLifetimeSeconds
	} else if expiresIn > maxTokenLifetimeSeconds {
		expiresIn = maxTokenLifetimeSeconds
	}
	// RFC 6749 §6: an omitted refresh_token means the old one stays valid.
	newRefresh := parsed.RefreshToken
	if newRefresh == "" {
		newRefresh = refreshTok
	}
	return Token{
		Access:  parsed.AccessToken,
		Refresh: newRefresh,
		Expiry:  now.UTC().Add(time.Duration(expiresIn) * time.Second),
		Scopes:  strings.Fields(parsed.Scope),
	}, nil
}
