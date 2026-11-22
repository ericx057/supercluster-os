package graphql

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ericx057/supercluster-dataplane/data/adapter/base"
	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"
)

// Kept at depth 4 so it passes the default depth bound.
const introspectionDocument = `query IntrospectionQuery {
  __schema {
    types {
      name
      kind
      fields {
        name
        type { name kind ofType { name kind } }
      }
    }
  }
}`

func (a *GraphqlAdapter) Introspect(ctx context.Context, conn core.Connection) (core.Schema, error) {
	c, ok := conn.(*graphqlConnection)
	if !ok {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_conn_invalid_type")
	}
	if c.closed.Load() {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_conn_closed")
	}
	if !c.cfg.AllowIntrospection {
		return introspectFromSDL(c.cfg.SchemaDocument, a.version)
	}
	return a.introspectLive(ctx, c)
}

func introspectFromSDL(sdl, version string) (core.Schema, error) {
	if strings.TrimSpace(sdl) == "" {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_introspect_sdl_empty")
	}
	doc, gerr := parser.ParseSchema(&ast.Source{Name: "schema", Input: sdl})
	if gerr != nil {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_introspect_sdl_parse")
	}
	out := core.Schema{
		AdapterID:      adapterID,
		AdapterVersion: version,
		RefreshedAt:    time.Now(),
	}
	for _, def := range doc.Definitions {
		if def.Kind != ast.Object && def.Kind != ast.Interface && def.Kind != ast.InputObject {
			continue
		}
		obj := core.SchemaObject{Name: def.Name, Kind: string(def.Kind)}
		for _, f := range def.Fields {
			obj.Columns = append(obj.Columns, core.SchemaColumn{
				Name:     f.Name,
				DataType: typeName(f.Type),
				Nullable: !f.Type.NonNull,
			})
		}
		out.Objects = append(out.Objects, obj)
	}
	return out, nil
}

func (a *GraphqlAdapter) introspectLive(ctx context.Context, c *graphqlConnection) (core.Schema, error) {
	body := mustMarshalIntrospection()
	if cerr := a.HttpAdapter.Gate(ctx, base.HttpOp{Op: "post", URL: c.cfg.Endpoint}); cerr != nil {
		return core.Schema{}, cerr
	}
	req, rerr := http.NewRequestWithContext(ctx, gqlMethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if rerr != nil {
		return core.Schema{}, core.Wrap(core.INTERNAL_ERROR, rerr)
	}
	req.Header.Set("Content-Type", gqlMediaType)
	req.Header.Set("Accept", gqlMediaType)
	req.ContentLength = int64(len(body))
	if err := c.auth.Apply(ctx, req); err != nil {
		return core.Schema{}, core.Wrap(core.INVALID_QUERY, err)
	}
	resp, err := a.runWithRetry(ctx, req)
	if err != nil {
		return core.Schema{}, a.errs.FromTransport(err)
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode >= 400 {
		peek, _ := io.ReadAll(io.LimitReader(resp.Body, bodyPeekCap))
		return core.Schema{}, a.errs.FromStatusWithBody(resp.StatusCode, peek)
	}
	cappedBody, capErr := a.HttpAdapter.ResponseCap().Apply(resp)
	if capErr != nil {
		return core.Schema{}, core.Wrap(core.RESULT_TOO_LARGE, capErr)
	}
	raw, readErr := readAllResponseBody(cappedBody)
	if readErr != nil {
		return core.Schema{}, core.Wrap(core.RESULT_TOO_LARGE, readErr)
	}
	if gqlErr := a.errs.FromStatusWithBody(resp.StatusCode, raw); gqlErr != nil {
		return core.Schema{}, gqlErr
	}
	return parseIntrospection(raw, a.version)
}

func mustMarshalIntrospection() []byte {
	body, err := json.Marshal(struct {
		Query         string `json:"query"`
		OperationName string `json:"operationName"`
	}{Query: introspectionDocument, OperationName: "IntrospectionQuery"})
	if err != nil {
		return []byte(`{"query":"","operationName":"IntrospectionQuery"}`)
	}
	return body
}

func readAllResponseBody(b base.Body) ([]byte, error) {
	if !b.Streamed {
		return b.Bytes, nil
	}
	defer b.Stream.Close()
	buf := new(bytes.Buffer)
	if _, err := io.Copy(buf, b.Stream); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func parseIntrospection(raw []byte, version string) (core.Schema, error) {
	if len(raw) == 0 {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_introspect_parse")
	}
	var env struct {
		Data struct {
			Schema struct {
				Types []struct {
					Name   string `json:"name"`
					Kind   string `json:"kind"`
					Fields []struct {
						Name string         `json:"name"`
						Type introspectType `json:"type"`
					} `json:"fields"`
				} `json:"types"`
			} `json:"__schema"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_introspect_parse")
	}
	if len(env.Data.Schema.Types) == 0 {
		return core.Schema{}, core.New(core.INVALID_QUERY, "graphql_introspect_empty_schema")
	}
	out := core.Schema{
		AdapterID:      adapterID,
		AdapterVersion: version,
		RefreshedAt:    time.Now(),
	}
	for _, ty := range env.Data.Schema.Types {
		if strings.HasPrefix(ty.Name, "__") {
			continue
		}
		obj := core.SchemaObject{Name: ty.Name, Kind: ty.Kind}
		for _, f := range ty.Fields {
			obj.Columns = append(obj.Columns, core.SchemaColumn{
				Name:     f.Name,
				DataType: f.Type.dataType(),
			})
		}
		out.Objects = append(out.Objects, obj)
	}
	return out, nil
}

type introspectType struct {
	Name   string          `json:"name"`
	Kind   string          `json:"kind"`
	OfType *introspectType `json:"ofType,omitempty"`
}

func (t introspectType) dataType() string {
	if t.Name != "" {
		return t.Name
	}
	if t.OfType != nil {
		switch t.Kind {
		case "NON_NULL":
			return t.OfType.dataType() + "!"
		case "LIST":
			return "[" + t.OfType.dataType() + "]"
		}
	}
	return t.Kind
}

func typeName(t *ast.Type) string {
	if t == nil {
		return ""
	}
	if t.NamedType != "" {
		if t.NonNull {
			return t.NamedType + "!"
		}
		return t.NamedType
	}
	inner := typeName(t.Elem)
	if t.NonNull {
		return "[" + inner + "]!"
	}
	return "[" + inner + "]"
}
