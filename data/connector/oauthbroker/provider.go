package oauthbroker

import "net/http"

type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

type ProviderConfig struct {
	TokenURL     string
	ClientID     string
	ClientSecret string // never logged or included in an error
}
