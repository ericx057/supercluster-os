package salesforce

import (
	"context"
	"net/http"
	"reflect"
	"slices"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

const sfRedactYAML = `
schema_version: 1
agents:
  reader:
    sources:
      salesforce_prod:
        operations:
          - verb: read
            tables: ["Account"]
            columns:
              exclude: [SSN__c]
`

func gatedSFStream(t *testing.T, yaml, records string) ([]string, [][]any, error) {
	t.Helper()
	drv := driverFunc(func(context.Context, *http.Request) (*http.Response, error) {
		return jsonResp(200, `{"done":true,"records":`+records+`}`), nil
	})
	svc := buildSFPolicyService(t, yaml, "acme", "reader")
	a := newGatedSFAdapter(t, drv, svc, policy.Caller{AgentID: "a1", Role: "reader", TenantID: "acme"})
	conn := mustConnect(t, a)
	defer a.Close(conn)
	st, err := a.Stream(context.Background(), conn, core.Query{Target: "Account"})
	if err != nil {
		return nil, nil, err
	}
	defer st.Close()
	r := st.(core.RowReader)
	var rows [][]any
	for st.Next(context.Background()) {
		rows = append(rows, append([]any(nil), r.Row()...))
	}
	return r.Columns(), rows, st.Err()
}

func TestStreamGate_TenantRowFilterYieldsOnlyMatchingRows(t *testing.T) {
	cols, rows, err := gatedSFStream(t, sfRowFilterYAML,
		`[{"Id":"1","tenant_id":"acme"},{"Id":"2","tenant_id":"other"},{"Id":"3","tenant_id":null},{"Id":"4","tenant_id":"acme"}]`)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	want := [][]any{{"1", "acme"}, {"4", "acme"}}
	if !reflect.DeepEqual(cols, []string{"Id", "tenant_id"}) || !reflect.DeepEqual(rows, want) {
		t.Fatalf("got %v %v, want %v", cols, rows, want)
	}
}

func TestStreamGate_RowFilterColumnAbsentRefuses(t *testing.T) {
	_, rows, err := gatedSFStream(t, sfRowFilterYAML, `[{"Id":"1"},{"Id":"2","tenant_id":"acme"}]`)
	if errCode(err) != core.FEATURE_DISABLED {
		t.Fatalf("err = %v, want FEATURE_DISABLED", err)
	}
	if len(rows) != 0 {
		t.Fatalf("rows leaked: %v", rows)
	}
}

func TestStreamGate_RedactedColumnNeverAppears(t *testing.T) {
	cols, rows, err := gatedSFStream(t, sfRedactYAML, `[{"Id":"1","SSN__c":"111"},{"Id":"2","SSN__c":"222"}]`)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if slices.Contains(cols, "SSN__c") || !reflect.DeepEqual(rows, [][]any{{"1"}, {"2"}}) {
		t.Fatalf("got %v %v", cols, rows)
	}
}
