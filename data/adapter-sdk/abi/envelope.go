package abi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
)

const MaxEnvelopeBytes = 16 * 1024 * 1024

type Request struct {
	Method Method `json:"method"`
	// Guests dispatch on Method; MethodName is for debugging only.
	MethodName string          `json:"method_name"`
	CallID     string          `json:"call_id"`
	Payload    json.RawMessage `json:"payload"`
	// Ext holds unknown top-level fields so newer peers can extend the envelope.
	Ext map[string]json.RawMessage `json:"-"`
}

// "ext" is deliberately absent: its wrapper is unwrapped on decode, so an Ext
// key literally named "ext" must survive a round-trip.
var requestKnownFields = map[string]struct{}{
	"method":      {},
	"method_name": {},
	"call_id":     {},
	"payload":     {},
}

func (r *Request) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("abi: Request.UnmarshalJSON: %w", err)
	}

	if v, ok := raw["method"]; ok {
		var id uint8
		if err := json.Unmarshal(v, &id); err != nil {
			return fmt.Errorf("abi: Request.method: %w", err)
		}
		r.Method = Method(id)
	}
	if v, ok := raw["method_name"]; ok {
		if err := json.Unmarshal(v, &r.MethodName); err != nil {
			return fmt.Errorf("abi: Request.method_name: %w", err)
		}
	}
	if v, ok := raw["call_id"]; ok {
		if err := json.Unmarshal(v, &r.CallID); err != nil {
			return fmt.Errorf("abi: Request.call_id: %w", err)
		}
	}
	if v, ok := raw["payload"]; ok {
		r.Payload = v
	}
	r.Ext = mergeExt(r.Ext, raw, requestKnownFields)
	return nil
}

// Ext keys are emitted sorted so equal requests encode to identical bytes.
func (r Request) MarshalJSON() ([]byte, error) {
	type knownFields struct {
		Method uint8 `json:"method"`
		// Guests dispatch on Method; MethodName is for debugging only.
		MethodName string          `json:"method_name"`
		CallID     string          `json:"call_id"`
		Payload    json.RawMessage `json:"payload"`
	}
	payload := r.Payload
	if payload == nil {
		payload = json.RawMessage("null")
	}
	known, err := json.Marshal(knownFields{
		Method:     uint8(r.Method),
		MethodName: r.MethodName,
		CallID:     r.CallID,
		Payload:    payload,
	})
	if err != nil {
		return nil, err
	}
	return appendExtFields(known, r.Ext, requestKnownFields), nil
}

func (r Request) Validate() error {
	if r.CallID == "" {
		return errors.New("abi: Request.call_id must not be empty")
	}
	if !r.Method.Valid() {
		return fmt.Errorf("%w: method ID %d is not assigned", ErrUnknownMethod, uint8(r.Method))
	}
	return nil
}

// ErrorEnvelope matches core.Error's JSON encoding.
type ErrorEnvelope struct {
	Code    string `json:"code"`
	CodeInt int    `json:"code_int"`
	// Message must not contain row values, schema details, or system internals.
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	// Fields holds attribute keys only, never values.
	Fields []string `json:"fields,omitempty"`
}

type Response struct {
	CallID string                     `json:"call_id"`
	OK     bool                       `json:"ok"`
	Result json.RawMessage            `json:"result"`
	Error  *ErrorEnvelope             `json:"error"`
	Ext    map[string]json.RawMessage `json:"-"`
}

// "ext" is deliberately absent, as in requestKnownFields.
var responseKnownFields = map[string]struct{}{
	"call_id": {},
	"ok":      {},
	"result":  {},
	"error":   {},
}

func (r *Response) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("abi: Response.UnmarshalJSON: %w", err)
	}

	if v, ok := raw["call_id"]; ok {
		if err := json.Unmarshal(v, &r.CallID); err != nil {
			return fmt.Errorf("abi: Response.call_id: %w", err)
		}
	}
	if v, ok := raw["ok"]; ok {
		if err := json.Unmarshal(v, &r.OK); err != nil {
			return fmt.Errorf("abi: Response.ok: %w", err)
		}
	}
	if v, ok := raw["result"]; ok {
		r.Result = v
	}
	if v, ok := raw["error"]; ok {
		if string(v) != "null" {
			var env ErrorEnvelope
			if err := json.Unmarshal(v, &env); err != nil {
				return fmt.Errorf("abi: Response.error: %w", err)
			}
			r.Error = &env
		}
	}
	r.Ext = mergeExt(r.Ext, raw, responseKnownFields)
	return nil
}

// Ext keys are emitted sorted so equal responses encode to identical bytes.
func (r Response) MarshalJSON() ([]byte, error) {
	type knownFields struct {
		CallID string          `json:"call_id"`
		OK     bool            `json:"ok"`
		Result json.RawMessage `json:"result"`
		Error  *ErrorEnvelope  `json:"error"`
	}
	known, err := json.Marshal(knownFields{
		CallID: r.CallID,
		OK:     r.OK,
		Result: r.Result,
		Error:  r.Error,
	})
	if err != nil {
		return nil, err
	}
	return appendExtFields(known, r.Ext, responseKnownFields), nil
}

func (r Response) Validate() error {
	if r.CallID == "" {
		return errors.New("abi: Response.call_id must not be empty")
	}
	if r.OK && r.Error != nil {
		return errors.New("abi: Response: ok=true but error is non-nil")
	}
	if !r.OK && r.Error == nil {
		return errors.New("abi: Response: ok=false but error is nil")
	}
	return nil
}

// mergeExt folds the "ext" wrapper object and every unknown top-level field of raw into ext.
func mergeExt(ext map[string]json.RawMessage, raw map[string]json.RawMessage, knownFields map[string]struct{}) map[string]json.RawMessage {
	if v, ok := raw["ext"]; ok {
		var wrapped map[string]json.RawMessage
		if err := json.Unmarshal(v, &wrapped); err == nil {
			if ext == nil {
				ext = make(map[string]json.RawMessage)
			}
			for k, val := range wrapped {
				ext[k] = val
			}
		}
	}

	for k, v := range raw {
		if _, known := knownFields[k]; !known {
			if ext == nil {
				ext = make(map[string]json.RawMessage)
			}
			ext[k] = v
		}
	}
	return ext
}

// appendExtFields splices ext into the encoded JSON object known, skipping reserved keys.
func appendExtFields(known []byte, ext map[string]json.RawMessage, reserved map[string]struct{}) []byte {
	if len(ext) == 0 {
		return known
	}
	extKeys := make([]string, 0, len(ext))
	for k := range ext {
		if _, isReserved := reserved[k]; !isReserved {
			extKeys = append(extKeys, k)
		}
	}
	sort.Strings(extKeys)
	if len(extKeys) == 0 {
		return known
	}
	out := known[:len(known)-1] // strip trailing "}"
	for _, k := range extKeys {
		keyBytes, _ := json.Marshal(k) // cannot fail for a string
		out = append(out, ',')
		out = append(out, keyBytes...)
		out = append(out, ':')
		out = append(out, ext[k]...)
	}
	out = append(out, '}')
	return out
}

func EncodeRequest(w io.Writer, r Request) error {
	return json.NewEncoder(w).Encode(r)
}

type limitedReader struct {
	src      io.Reader
	limit    int
	read     int
	exceeded bool
}

func (lr *limitedReader) Read(p []byte) (int, error) {
	if lr.exceeded {
		return 0, fmt.Errorf("abi: envelope exceeds %d byte size cap", lr.limit)
	}
	// One byte past the limit is allowed through so an oversized envelope is detected.
	remaining := lr.limit - lr.read + 1
	if len(p) > remaining {
		p = p[:remaining]
	}
	n, err := lr.src.Read(p)
	lr.read += n
	if lr.read > lr.limit {
		lr.exceeded = true
		return n, fmt.Errorf("abi: envelope exceeds %d byte size cap", lr.limit)
	}
	return n, err
}

// DecodeRequest rejects input longer than maxBytes.
func DecodeRequest(r io.Reader, maxBytes int) (Request, error) {
	if maxBytes <= 0 {
		return Request{}, fmt.Errorf("abi: maxBytes must be positive, got %d", maxBytes)
	}
	lr := &limitedReader{src: r, limit: maxBytes}
	var req Request
	if err := json.NewDecoder(lr).Decode(&req); err != nil {
		if lr.exceeded {
			return Request{}, fmt.Errorf("abi: envelope exceeds %d byte size cap", maxBytes)
		}
		return Request{}, fmt.Errorf("abi: DecodeRequest: %w", err)
	}
	return req, nil
}
