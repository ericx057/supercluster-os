package salesforce

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func (a *SalesforceAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	c, ok := conn.(*sfConnection)
	if !ok || c.closed.Load() {
		return core.Schema{}, core.New(core.INVALID_QUERY, "salesforce_conn_invalid")
	}
	if err := ctx.Err(); err != nil {
		return core.Schema{}, core.Wrap(core.QUERY_TIMEOUT, err)
	}
	if c.cfg.SObject == "" {
		return core.Schema{}, core.New(core.INVALID_QUERY, "salesforce_introspect_no_sobject")
	}
	endpoint := c.cfg.InstanceURL + "/services/data/" + c.cfg.APIVersion +
		"/sobjects/" + url.PathEscape(c.cfg.SObject) + "/describe"
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "get", URL: endpoint}); cerr != nil {
		return core.Schema{}, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if rerr != nil {
		return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Accept", "application/json")
	if err := c.auth.Apply(ctx, req); err != nil {
		return core.Schema{}, core.Wrap(core.PERMISSION_DENIED, err)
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
	obj, perr := parseDescribe(raw)
	if perr != nil {
		return core.Schema{}, perr
	}
	return core.Schema{
		AdapterID:      adapterID,
		AdapterVersion: a.version,
		RefreshedAt:    time.Now(),
		Objects:        []core.SchemaObject{obj},
	}, nil
}

func parseDescribe(raw []byte) (core.SchemaObject, *core.Error) {
	if len(raw) == 0 {
		return core.SchemaObject{}, core.New(core.INVALID_QUERY, "salesforce_describe_empty")
	}
	var describe struct {
		Name   string `json:"name"`
		Fields []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nillable bool   `json:"nillable"`
		} `json:"fields"`
	}
	if err := json.Unmarshal(raw, &describe); err != nil {
		return core.SchemaObject{}, core.New(core.INVALID_QUERY, "salesforce_describe_parse")
	}
	if describe.Name == "" {
		return core.SchemaObject{}, core.New(core.INVALID_QUERY, "salesforce_describe_missing_name")
	}
	obj := core.SchemaObject{Name: describe.Name, Kind: "sobject"}
	for _, f := range describe.Fields {
		obj.Columns = append(obj.Columns, core.SchemaColumn{
			Name:     f.Name,
			DataType: f.Type,
			Nullable: f.Nillable,
		})
	}
	return obj, nil
}
