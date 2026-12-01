package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

// Introspect fetches OpenAPI through the same AllowList and HttpDriver as requests.
func (a *RestAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	c, ok := conn.(*restConnection)
	if !ok || c.closed.Load() {
		return core.Schema{}, core.New(core.INVALID_QUERY, "rest_conn_invalid")
	}
	schema := core.Schema{
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		RefreshedAt:    time.Now(),
	}
	if c.cfg.OpenAPIURL == "" {
		schema.Objects = []core.SchemaObject{{Name: "free-form", Kind: "endpoint"}}
		return schema, nil
	}
	endpoint := c.cfg.OpenAPIURL
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: endpoint}); cerr != nil {
		return core.Schema{}, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if rerr != nil {
		return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Accept", "application/json")
	if err := c.auth.Apply(ctx, req); err != nil {
		return core.Schema{}, core.Wrap(core.INVALID_QUERY, err)
	}
	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return core.Schema{}, a.errs.FromTransport(err)
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyReadLimit))
		return core.Schema{}, a.errs.FromStatusWithBody(resp.StatusCode, body)
	}
	body, capErr := a.ResponseCap().Apply(resp)
	if capErr != nil {
		return core.Schema{}, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	raw := body.Bytes
	if body.Streamed {
		buf := new(bytes.Buffer)
		_, copyErr := io.Copy(buf, body.Stream)
		_ = body.Stream.Close()
		if copyErr != nil {
			return core.Schema{}, core.Wrap(core.RESULT_TOO_LARGE, copyErr)
		}
		raw = buf.Bytes()
	}
	objects, perr := parseOpenAPI(raw)
	if perr != nil {
		return core.Schema{}, perr
	}
	schema.Objects = objects
	return schema, nil
}

// Component refs are not resolved: circular schemas would bloat the catalogue.
type openAPIDoc struct {
	OpenAPI string                     `json:"openapi"`
	Paths   map[string]openAPIPathItem `json:"paths"`
}

type openAPIPathItem struct {
	Get    *openAPIOperation `json:"get,omitempty"`
	Post   *openAPIOperation `json:"post,omitempty"`
	Put    *openAPIOperation `json:"put,omitempty"`
	Patch  *openAPIOperation `json:"patch,omitempty"`
	Delete *openAPIOperation `json:"delete,omitempty"`
	Head   *openAPIOperation `json:"head,omitempty"`
}

type openAPIOperation struct {
	Parameters []openAPIParameter `json:"parameters,omitempty"`
}

type openAPIParameter struct {
	Name     string `json:"name"`
	In       string `json:"in"`
	Required bool   `json:"required,omitempty"`
}

func parseOpenAPI(raw []byte) ([]core.SchemaObject, error) {
	if len(raw) == 0 {
		return nil, core.New(core.INVALID_QUERY, "rest_introspect_openapi_empty")
	}
	var doc openAPIDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, core.New(core.INVALID_QUERY, "rest_introspect_openapi_parse")
	}
	if doc.OpenAPI == "" {
		return nil, core.New(core.INVALID_QUERY, "rest_introspect_openapi_missing_version")
	}
	var out []core.SchemaObject
	for path, item := range doc.Paths {
		obj := core.SchemaObject{Name: path, Kind: "endpoint"}
		for _, op := range opsFor(item) {
			for _, p := range op.Parameters {
				obj.Columns = append(obj.Columns, core.SchemaColumn{
					Name:     p.Name,
					DataType: paramType(p),
					Nullable: !p.Required,
				})
			}
		}
		out = append(out, obj)
	}
	return out, nil
}

func opsFor(p openAPIPathItem) []*openAPIOperation {
	var out []*openAPIOperation
	for _, o := range []*openAPIOperation{p.Get, p.Post, p.Put, p.Patch, p.Delete, p.Head} {
		if o != nil {
			out = append(out, o)
		}
	}
	return out
}

func paramType(p openAPIParameter) string {
	switch p.In {
	case "query":
		return "query-param"
	case "path":
		return "path-param"
	case "header":
		return "header-param"
	case "cookie":
		return "cookie-param"
	}
	return "param"
}
