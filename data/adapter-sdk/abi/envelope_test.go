package abi_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter-sdk/abi"
	core "github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func TestRequestRoundTrip(t *testing.T) {
	t.Parallel()
	payload := json.RawMessage(`{"table":"users","limit":10}`)
	orig := abi.Request{
		Method:     abi.MethodQuery,
		MethodName: abi.MethodQuery.String(),
		CallID:     "test-call-id-1",
		Payload:    payload,
	}

	var buf bytes.Buffer
	if err := abi.EncodeRequest(&buf, orig); err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}

	got, err := abi.DecodeRequest(&buf, abi.MaxEnvelopeBytes)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}

	if got.Method != orig.Method {
		t.Errorf("Method: want %v, got %v", orig.Method, got.Method)
	}
	if got.MethodName != orig.MethodName {
		t.Errorf("MethodName: want %q, got %q", orig.MethodName, got.MethodName)
	}
	if got.CallID != orig.CallID {
		t.Errorf("CallID: want %q, got %q", orig.CallID, got.CallID)
	}
	if !bytes.Equal(got.Payload, orig.Payload) {
		t.Errorf("Payload: want %s, got %s", orig.Payload, got.Payload)
	}
}

func TestResponseOkRoundTrip(t *testing.T) {
	t.Parallel()
	result := json.RawMessage(`{"rows":[{"id":1}]}`)
	orig := abi.Response{
		CallID: "test-call-id-2",
		OK:     true,
		Result: result,
	}

	data, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var got abi.Response
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if got.CallID != orig.CallID {
		t.Errorf("CallID: want %q, got %q", orig.CallID, got.CallID)
	}
	if got.OK != orig.OK {
		t.Errorf("OK: want %v, got %v", orig.OK, got.OK)
	}
	if !bytes.Equal(got.Result, orig.Result) {
		t.Errorf("Result: want %s, got %s", orig.Result, got.Result)
	}
}

func TestResponseErrorRoundTrip(t *testing.T) {
	t.Parallel()
	orig := abi.Response{
		CallID: "test-call-id-3",
		OK:     false,
		Error: &abi.ErrorEnvelope{
			Code:      "PERMISSION_DENIED",
			CodeInt:   int(core.PERMISSION_DENIED),
			Message:   "permission_denied",
			Retryable: false,
			Fields:    []string{"source_id"},
		},
	}

	data, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var got abi.Response
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if got.Error == nil {
		t.Fatal("Error: want non-nil, got nil")
	}
	if got.Error.Code != orig.Error.Code {
		t.Errorf("Error.Code: want %q, got %q", orig.Error.Code, got.Error.Code)
	}
	if got.Error.CodeInt != orig.Error.CodeInt {
		t.Errorf("Error.CodeInt: want %d, got %d", orig.Error.CodeInt, got.Error.CodeInt)
	}
	if got.Error.Message != orig.Error.Message {
		t.Errorf("Error.Message: want %q, got %q", orig.Error.Message, got.Error.Message)
	}
	if got.Error.Retryable != orig.Error.Retryable {
		t.Errorf("Error.Retryable: want %v, got %v", orig.Error.Retryable, got.Error.Retryable)
	}
	if len(got.Error.Fields) != 1 || got.Error.Fields[0] != "source_id" {
		t.Errorf("Error.Fields: want [source_id], got %v", got.Error.Fields)
	}
}

func TestUnknownFieldsPreserved(t *testing.T) {
	t.Parallel()
	orig := abi.Request{
		Method:     abi.MethodPing,
		MethodName: abi.MethodPing.String(),
		CallID:     "unknown-fields-test",
		Payload:    json.RawMessage(`{}`),
	}

	data, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	injected := bytes.TrimSuffix(data, []byte("}"))
	injected = append(injected, []byte(`,"future_flag":"x"}`)...)

	var buf bytes.Buffer
	buf.Write(injected)

	got, err := abi.DecodeRequest(&buf, abi.MaxEnvelopeBytes)
	if err != nil {
		t.Fatalf("DecodeRequest with injected field: %v", err)
	}

	if got.Ext == nil {
		t.Fatal("Ext: want non-nil after unknown field injection, got nil")
	}
	raw, ok := got.Ext["future_flag"]
	if !ok {
		t.Fatalf("Ext: missing key 'future_flag'; Ext=%v", got.Ext)
	}
	var val string
	if err := json.Unmarshal(raw, &val); err != nil {
		t.Fatalf("Ext[future_flag] unmarshal: %v", err)
	}
	if val != "x" {
		t.Errorf("Ext[future_flag]: want %q, got %q", "x", val)
	}

	var buf2 bytes.Buffer
	if err := abi.EncodeRequest(&buf2, got); err != nil {
		t.Fatalf("EncodeRequest after re-encode: %v", err)
	}
	reEncoded := buf2.String()
	if !strings.Contains(reEncoded, "future_flag") {
		t.Errorf("re-encoded JSON missing future_flag: %s", reEncoded)
	}
}

func TestEmptyPayloadIsNull(t *testing.T) {
	t.Parallel()
	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: abi.MethodPing.String(),
		CallID:     "null-payload-test",
	}

	var buf bytes.Buffer
	if err := abi.EncodeRequest(&buf, req); err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}

	encoded := buf.String()
	if !strings.Contains(encoded, `"payload":null`) {
		t.Errorf("expected payload:null in encoded JSON, got: %s", encoded)
	}
}

func TestCallIDRequired(t *testing.T) {
	t.Parallel()
	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: abi.MethodPing.String(),
		Payload:    json.RawMessage(`{}`),
	}
	if err := req.Validate(); err == nil {
		t.Error("Validate(): want error for empty call_id, got nil")
	}
}

func TestErrorEnvelopeMatchesCoreError(t *testing.T) {
	t.Parallel()

	coreJSON := `{"code":"PERMISSION_DENIED","code_int":1,"message":"permission_denied","retryable":false,"fields":["source_id"]}`

	env := abi.ErrorEnvelope{
		Code:      "PERMISSION_DENIED",
		CodeInt:   int(core.PERMISSION_DENIED),
		Message:   "permission_denied",
		Retryable: false,
		Fields:    []string{"source_id"},
	}
	envData, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("Marshal ErrorEnvelope: %v", err)
	}

	var coreMap, envMap map[string]interface{}
	if err := json.Unmarshal([]byte(coreJSON), &coreMap); err != nil {
		t.Fatalf("unmarshal coreJSON: %v", err)
	}
	if err := json.Unmarshal(envData, &envMap); err != nil {
		t.Fatalf("unmarshal envData: %v", err)
	}

	coreKeys := make([]string, 0, len(coreMap))
	for k := range coreMap {
		coreKeys = append(coreKeys, k)
	}
	for _, k := range coreKeys {
		if _, ok := envMap[k]; !ok {
			t.Errorf("ErrorEnvelope missing JSON key %q (present in core.Error output)", k)
		}
	}
	for k := range envMap {
		if _, ok := coreMap[k]; !ok {
			t.Errorf("ErrorEnvelope has extra JSON key %q not in core.Error output", k)
		}
	}
}

func TestPayloadByteFidelity(t *testing.T) {
	t.Parallel()
	origPayload := `{"a":1,"b":[2,3]}`
	req := abi.Request{
		Method:     abi.MethodQuery,
		MethodName: abi.MethodQuery.String(),
		CallID:     "payload-fidelity-test",
		Payload:    json.RawMessage(origPayload),
	}

	var buf bytes.Buffer
	if err := abi.EncodeRequest(&buf, req); err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}

	got, err := abi.DecodeRequest(&buf, abi.MaxEnvelopeBytes)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}

	var origVal, gotVal interface{}
	if err := json.Unmarshal([]byte(origPayload), &origVal); err != nil {
		t.Fatalf("unmarshal origPayload: %v", err)
	}
	if err := json.Unmarshal(got.Payload, &gotVal); err != nil {
		t.Fatalf("unmarshal got.Payload: %v", err)
	}

	origReencoded, _ := json.Marshal(origVal)
	gotReencoded, _ := json.Marshal(gotVal)
	if !bytes.Equal(origReencoded, gotReencoded) {
		t.Errorf("payload semantic mismatch: want %s, got %s", origReencoded, gotReencoded)
	}
}

func TestRejectMethodOutOfRange(t *testing.T) {
	t.Parallel()
	req := abi.Request{
		Method:     abi.Method(255),
		MethodName: "Unknown",
		CallID:     "out-of-range-test",
		Payload:    json.RawMessage(`{}`),
	}
	err := req.Validate()
	if !errors.Is(err, abi.ErrUnknownMethod) {
		t.Errorf("Validate(): want ErrUnknownMethod for method 255, got %v", err)
	}
}

func TestEnvelopeSizeCap(t *testing.T) {
	t.Parallel()

	oversized := strings.NewReader(strings.Repeat("x", abi.MaxEnvelopeBytes+1))
	_, err := abi.DecodeRequest(oversized, abi.MaxEnvelopeBytes)
	if err == nil {
		t.Error("DecodeRequest: want error for oversized payload, got nil")
	}
}

func TestResponseValidateOkWithError(t *testing.T) {
	t.Parallel()
	r := abi.Response{
		CallID: "validate-test",
		OK:     true,
		Error:  &abi.ErrorEnvelope{Code: "PERMISSION_DENIED"},
	}
	if err := r.Validate(); err == nil {
		t.Error("Validate(): want error for ok=true with non-nil Error, got nil")
	}
}

func TestResponseValidateFailWithNilError(t *testing.T) {
	t.Parallel()
	r := abi.Response{
		CallID: "validate-fail-test",
		OK:     false,
		Error:  nil,
	}
	if err := r.Validate(); err == nil {
		t.Error("Validate(): want error for ok=false with nil Error, got nil")
	}
}

func TestResponseValidateOkNilError(t *testing.T) {
	t.Parallel()
	r := abi.Response{
		CallID: "validate-ok-test",
		OK:     true,
		Result: json.RawMessage(`{}`),
	}
	if err := r.Validate(); err != nil {
		t.Errorf("Validate(): want nil for valid ok response, got %v", err)
	}
}

func TestRequestUnmarshalBadJSON(t *testing.T) {
	t.Parallel()
	bad := strings.NewReader("{not valid json}")
	_, err := abi.DecodeRequest(bad, abi.MaxEnvelopeBytes)
	if err == nil {
		t.Error("DecodeRequest: want error for malformed JSON, got nil")
	}
}

func TestRequestExtFieldMergeViaExtKey(t *testing.T) {
	t.Parallel()

	raw := `{"method":2,"method_name":"Ping","call_id":"ext-merge-test","payload":{},"ext":{"nested_key":"nested_val"}}`
	got, err := abi.DecodeRequest(strings.NewReader(raw), abi.MaxEnvelopeBytes)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if got.Ext == nil {
		t.Fatal("Ext: want non-nil after ext field merge, got nil")
	}
	raw2, ok := got.Ext["nested_key"]
	if !ok {
		t.Fatalf("Ext: missing nested_key; Ext=%v", got.Ext)
	}
	var val string
	if err := json.Unmarshal(raw2, &val); err != nil {
		t.Fatalf("Ext[nested_key] unmarshal: %v", err)
	}
	if val != "nested_val" {
		t.Errorf("Ext[nested_key]: want %q, got %q", "nested_val", val)
	}
}

func TestRequestValidateValid(t *testing.T) {
	t.Parallel()
	req := abi.Request{
		Method:     abi.MethodPing,
		MethodName: abi.MethodPing.String(),
		CallID:     "valid-request",
		Payload:    json.RawMessage(`{}`),
	}
	if err := req.Validate(); err != nil {
		t.Errorf("Validate(): want nil for valid request, got %v", err)
	}
}

func TestDecodeRequestSmallLimit(t *testing.T) {
	t.Parallel()
	valid := `{"method":2,"method_name":"Ping","call_id":"x","payload":null}`
	_, err := abi.DecodeRequest(strings.NewReader(valid), 5)
	if err == nil {
		t.Error("DecodeRequest: want error with small limit, got nil")
	}
}

func TestUnmarshalBadMethodType(t *testing.T) {
	t.Parallel()
	bad := `{"method":"not-a-number","method_name":"Ping","call_id":"x","payload":null}`
	_, err := abi.DecodeRequest(strings.NewReader(bad), abi.MaxEnvelopeBytes)
	if err == nil {
		t.Error("DecodeRequest: want error for non-numeric method, got nil")
	}
}

func TestUnmarshalBadMethodNameType(t *testing.T) {
	t.Parallel()
	bad := `{"method":2,"method_name":99,"call_id":"x","payload":null}`
	_, err := abi.DecodeRequest(strings.NewReader(bad), abi.MaxEnvelopeBytes)
	if err == nil {
		t.Error("DecodeRequest: want error for non-string method_name, got nil")
	}
}

func TestUnmarshalBadCallIDType(t *testing.T) {
	t.Parallel()
	bad := `{"method":2,"method_name":"Ping","call_id":123,"payload":null}`
	_, err := abi.DecodeRequest(strings.NewReader(bad), abi.MaxEnvelopeBytes)
	if err == nil {
		t.Error("DecodeRequest: want error for non-string call_id, got nil")
	}
}

func TestUnmarshalNotAnObject(t *testing.T) {
	t.Parallel()
	bad := `[1, 2, 3]`
	_, err := abi.DecodeRequest(strings.NewReader(bad), abi.MaxEnvelopeBytes)
	if err == nil {
		t.Error("DecodeRequest: want error for non-object JSON, got nil")
	}
}

func TestRequestEncodeDeterministic(t *testing.T) {
	t.Parallel()
	req := abi.Request{
		Method:     abi.MethodQuery,
		MethodName: abi.MethodQuery.String(),
		CallID:     "deterministic-test-id",
		Payload:    json.RawMessage(`{"table":"orders","limit":50}`),
		Ext: map[string]json.RawMessage{
			"z_key": json.RawMessage(`"z"`),
			"a_key": json.RawMessage(`"a"`),
			"m_key": json.RawMessage(`123`),
		},
	}

	first, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("first Marshal: %v", err)
	}
	for i := 1; i < 100; i++ {
		got, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("Marshal iteration %d: %v", i, err)
		}
		if !bytes.Equal(first, got) {
			t.Fatalf("non-deterministic output at iteration %d:\nfirst: %s\ngot:   %s", i, first, got)
		}
	}
}

func TestResponseUnknownFieldsPreserved(t *testing.T) {
	t.Parallel()
	orig := abi.Response{
		CallID: "resp-unknown-fields-test",
		OK:     true,
		Result: json.RawMessage(`{"rows":[]}`),
	}

	data, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	injected := bytes.TrimSuffix(data, []byte("}"))
	injected = append(injected, []byte(`,"resp_future_flag":"y"}`)...)

	var got abi.Response
	if err := json.Unmarshal(injected, &got); err != nil {
		t.Fatalf("Unmarshal with injected field: %v", err)
	}

	if got.Ext == nil {
		t.Fatal("Ext: want non-nil after unknown field injection, got nil")
	}
	raw, ok := got.Ext["resp_future_flag"]
	if !ok {
		t.Fatalf("Ext: missing key 'resp_future_flag'; Ext=%v", got.Ext)
	}
	var val string
	if err := json.Unmarshal(raw, &val); err != nil {
		t.Fatalf("Ext[resp_future_flag] unmarshal: %v", err)
	}
	if val != "y" {
		t.Errorf("Ext[resp_future_flag]: want %q, got %q", "y", val)
	}

	reEncoded, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("re-Marshal: %v", err)
	}
	if !strings.Contains(string(reEncoded), "resp_future_flag") {
		t.Errorf("re-encoded JSON missing resp_future_flag: %s", reEncoded)
	}
}

func TestResponseEncodeDeterministic(t *testing.T) {
	t.Parallel()
	resp := abi.Response{
		CallID: "resp-deterministic-id",
		OK:     true,
		Result: json.RawMessage(`{"count":42}`),
		Ext: map[string]json.RawMessage{
			"z_resp": json.RawMessage(`"z"`),
			"a_resp": json.RawMessage(`"a"`),
		},
	}

	first, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("first Marshal: %v", err)
	}
	for i := 1; i < 100; i++ {
		got, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("Marshal iteration %d: %v", i, err)
		}
		if !bytes.Equal(first, got) {
			t.Fatalf("non-deterministic output at iteration %d:\nfirst: %s\ngot:   %s", i, first, got)
		}
	}
}

func TestResponseValidateCallIDRequired(t *testing.T) {
	t.Parallel()
	r := abi.Response{
		OK:     true,
		Result: json.RawMessage(`{}`),
	}
	if err := r.Validate(); err == nil {
		t.Error("Validate(): want error for empty call_id, got nil")
	}
}

func TestResponseUnmarshalBadJSON(t *testing.T) {
	t.Parallel()
	bad := `{not valid json}`
	var r abi.Response
	if err := json.Unmarshal([]byte(bad), &r); err == nil {
		t.Error("Unmarshal: want error for malformed JSON, got nil")
	}
}

func TestResponseUnmarshalBadCallID(t *testing.T) {
	t.Parallel()
	bad := `{"call_id":123,"ok":true,"result":null,"error":null}`
	var r abi.Response
	if err := json.Unmarshal([]byte(bad), &r); err == nil {
		t.Error("Unmarshal: want error for non-string call_id, got nil")
	}
}

func TestResponseUnmarshalBadOK(t *testing.T) {
	t.Parallel()
	bad := `{"call_id":"x","ok":"yes","result":null,"error":null}`
	var r abi.Response
	if err := json.Unmarshal([]byte(bad), &r); err == nil {
		t.Error("Unmarshal: want error for non-bool ok, got nil")
	}
}

func TestResponseUnmarshalBadError(t *testing.T) {
	t.Parallel()
	bad := `{"call_id":"x","ok":false,"result":null,"error":"not-an-object"}`
	var r abi.Response
	if err := json.Unmarshal([]byte(bad), &r); err == nil {
		t.Error("Unmarshal: want error for non-object error field, got nil")
	}
}

func TestResponseExtFieldMergeViaExtKey(t *testing.T) {
	t.Parallel()
	raw := `{"call_id":"ext-resp-test","ok":true,"result":null,"error":null,"ext":{"resp_nested":"val"}}`
	var got abi.Response
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.Ext == nil {
		t.Fatal("Ext: want non-nil after ext field merge, got nil")
	}
	rawVal, ok := got.Ext["resp_nested"]
	if !ok {
		t.Fatalf("Ext: missing resp_nested; Ext=%v", got.Ext)
	}
	var val string
	if err := json.Unmarshal(rawVal, &val); err != nil {
		t.Fatalf("Ext[resp_nested] unmarshal: %v", err)
	}
	if val != "val" {
		t.Errorf("Ext[resp_nested]: want %q, got %q", "val", val)
	}
}

func TestResponseExtNonObjectIgnored(t *testing.T) {
	t.Parallel()
	raw := `{"call_id":"ext-nonobj-test","ok":true,"result":null,"error":null,"ext":"not-an-object"}`
	var got abi.Response
	if err := json.Unmarshal([]byte(raw), &got); err != nil {
		t.Fatalf("Unmarshal: unexpected error: %v", err)
	}
	// "ext" key itself lands in Ext; non-object contents are not merged.
	if got.CallID != "ext-nonobj-test" {
		t.Errorf("CallID: want %q, got %q", "ext-nonobj-test", got.CallID)
	}
}

func TestDecodeRequestSecondReadAfterExceed(t *testing.T) {
	t.Parallel()
	longJSON := strings.Repeat(`{"method":2,"method_name":"Ping","call_id":"x","payload":null}`, 10)
	_, err := abi.DecodeRequest(strings.NewReader(longJSON), 5)
	if err == nil {
		t.Error("DecodeRequest: want error when input exceeds limit, got nil")
	}
}

func TestRequestMarshalExtAllReservedKeys(t *testing.T) {
	t.Parallel()

	req := abi.Request{
		Method:     abi.MethodQuery,
		MethodName: "Query",
		CallID:     "cid-reserved-ext",
		Payload:    json.RawMessage(`{"q":1}`),
		Ext: map[string]json.RawMessage{
			"method":      json.RawMessage(`99`),
			"method_name": json.RawMessage(`"shadow"`),
		},
	}

	data, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var got abi.Request
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.CallID != req.CallID {
		t.Errorf("CallID: want %q, got %q", req.CallID, got.CallID)
	}
	if got.Method != req.Method {
		t.Errorf("Method: want %v, got %v", req.Method, got.Method)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal raw: %v", err)
	}
	for _, want := range []string{"method", "method_name", "call_id", "payload"} {
		if _, ok := raw[want]; !ok {
			t.Errorf("expected key %q in output", want)
		}
	}
	if len(raw) != 4 {
		t.Errorf("expected exactly 4 keys in output, got %d: %v", len(raw), raw)
	}
}

func TestResponseUnmarshalNonObjectJSON(t *testing.T) {
	t.Parallel()

	bad := `[1,2,3]`
	var r abi.Response
	if err := json.Unmarshal([]byte(bad), &r); err == nil {
		t.Error("Unmarshal: want error for non-object JSON, got nil")
	}
}

func TestResponseUnmarshalBadOKType(t *testing.T) {
	t.Parallel()

	bad := `{"call_id":"x","ok":"not-a-bool","result":null,"error":null}`
	var r abi.Response
	if err := json.Unmarshal([]byte(bad), &r); err == nil {
		t.Error("Unmarshal: want error for non-bool ok, got nil")
	}
}

func TestResponseMarshalExtAllReservedKeys(t *testing.T) {
	t.Parallel()

	resp := abi.Response{
		CallID: "cid-resp-reserved-ext",
		OK:     true,
		Result: json.RawMessage(`{}`),
		Ext: map[string]json.RawMessage{
			"call_id": json.RawMessage(`"shadow"`),
			"ok":      json.RawMessage(`false`),
		},
	}

	data, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var got abi.Response
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if got.CallID != resp.CallID {
		t.Errorf("CallID: want %q, got %q", resp.CallID, got.CallID)
	}
	if got.OK != resp.OK {
		t.Errorf("OK: want %v, got %v", resp.OK, got.OK)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal raw: %v", err)
	}
	for _, want := range []string{"call_id", "ok", "result", "error"} {
		if _, ok := raw[want]; !ok {
			t.Errorf("expected key %q in output", want)
		}
	}
	if len(raw) != 4 {
		t.Errorf("expected exactly 4 keys in output, got %d: %v", len(raw), raw)
	}
}

type slowReader struct {
	data []byte
	pos  int
}

func (s *slowReader) Read(p []byte) (int, error) {
	if s.pos >= len(s.data) {
		return 0, io.EOF
	}
	p[0] = s.data[s.pos]
	s.pos++
	return 1, nil
}

func TestLimitedReaderExceededEarlyReturn(t *testing.T) {
	t.Parallel()

	longJSON := `{"method":2,"method_name":"Ping","call_id":"x","payload":null}`
	sr := &slowReader{data: []byte(longJSON)}

	_, err := abi.DecodeRequest(sr, 3)
	if err == nil {
		t.Error("DecodeRequest: want error when input exceeds limit, got nil")
	}
}

var _ = core.PERMISSION_DENIED
