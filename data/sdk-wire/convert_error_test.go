package sdkwire_test

import (
	"testing"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	sdkwire "github.com/ericx057/supercluster-dataplane/data/sdk-wire"
)

func TestErrorRoundTripEveryCode(t *testing.T) {
	t.Parallel()
	for _, code := range core.AllErrorCodes() {
		code := code
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			in := core.New(code, code.String())
			env := sdkwire.ErrorToEnvelope(in)
			if env == nil {
				t.Fatalf("ErrorToEnvelope(%s): got nil; want non-nil envelope", code)
			}
			if int32(env.Code) != int32(code) {
				t.Errorf("envelope.code = %d; want %d (code=%s)",
					int32(env.Code), int32(code), code)
			}
			if env.Message != code.String() {
				t.Errorf("envelope.message = %q; want %q", env.Message, code.String())
			}
			if env.Retryable != code.Retryable() {
				t.Errorf("envelope.retryable = %v; want %v (from code=%s)",
					env.Retryable, code.Retryable(), code)
			}
			out := sdkwire.ErrorFromEnvelope(env)
			if out == nil {
				t.Fatalf("ErrorFromEnvelope: got nil")
			}
			if int(out.Code) != int(code) {
				t.Errorf("round-trip code mismatch: got=%s want=%s", out.Code, code)
			}
			if out.Message != in.Message {
				t.Errorf("round-trip message mismatch: got=%q want=%q",
					out.Message, in.Message)
			}
		})
	}
}

func TestErrorEnvelopeRetryableComputedFromCode(t *testing.T) {
	t.Parallel()
	env := &sdkwire.ErrorEnvelope{
		Code:      sdkwire.ERROR_CODE_PERMISSION_DENIED,
		Message:   "PERMISSION_DENIED",
		Retryable: true,
		Fields:    nil,
	}
	out := sdkwire.ErrorFromEnvelope(env)
	if out == nil {
		t.Fatalf("ErrorFromEnvelope: got nil")
	}
	if out.Code.Retryable() {
		t.Errorf("PERMISSION_DENIED.Retryable() = true; core invariant violated")
	}
	if out.Code != core.PERMISSION_DENIED {
		t.Errorf("decoded code = %s; want PERMISSION_DENIED", out.Code)
	}
}

func TestErrorEnvelopeFieldKeysPreserved(t *testing.T) {
	t.Parallel()
	in := core.Wrap(core.SOURCE_UNAVAILABLE, nil,
		core.Field{Key: "source_id", Value: "src-1"},
		core.Field{Key: "endpoint", Value: "tcp://host:5432"},
		core.Field{Key: "tenant", Value: "acme"},
	)
	if len(in.FieldKeys) != 3 {
		t.Fatalf("setup: in.FieldKeys length = %d; want 3", len(in.FieldKeys))
	}

	env := sdkwire.ErrorToEnvelope(in)
	if env == nil {
		t.Fatalf("ErrorToEnvelope: got nil")
	}
	if len(env.Fields) != len(in.FieldKeys) {
		t.Errorf("envelope.fields length = %d; want %d",
			len(env.Fields), len(in.FieldKeys))
	}
	gotSet := make(map[string]bool, len(env.Fields))
	for _, k := range env.Fields {
		gotSet[k] = true
	}
	for _, want := range in.FieldKeys {
		if !gotSet[want] {
			t.Errorf("envelope.fields missing %q", want)
		}
	}

	out := sdkwire.ErrorFromEnvelope(env)
	if out == nil {
		t.Fatalf("ErrorFromEnvelope: got nil")
	}
	if len(out.FieldKeys) != len(in.FieldKeys) {
		t.Errorf("round-trip FieldKeys length = %d; want %d",
			len(out.FieldKeys), len(in.FieldKeys))
	}
	roundSet := make(map[string]bool, len(out.FieldKeys))
	for _, k := range out.FieldKeys {
		roundSet[k] = true
	}
	for _, want := range in.FieldKeys {
		if !roundSet[want] {
			t.Errorf("round-trip FieldKeys missing %q", want)
		}
	}
}

func TestErrorToEnvelopeNil(t *testing.T) {
	t.Parallel()
	if env := sdkwire.ErrorToEnvelope(nil); env != nil {
		t.Errorf("ErrorToEnvelope(nil) = %#v; want nil", env)
	}
}

func TestErrorFromEnvelopeNil(t *testing.T) {
	t.Parallel()
	if e := sdkwire.ErrorFromEnvelope(nil); e != nil {
		t.Errorf("ErrorFromEnvelope(nil) = %#v; want nil", e)
	}
}

func TestErrorRetryableTruthTable(t *testing.T) {
	t.Parallel()
	retryable := map[core.ErrorCode]bool{
		core.RATE_LIMITED:       true,
		core.QUERY_TIMEOUT:      true,
		core.SOURCE_UNAVAILABLE: true,
	}
	for _, code := range core.AllErrorCodes() {
		want := retryable[code]
		in := core.New(code, code.String())
		env := sdkwire.ErrorToEnvelope(in)
		if env == nil {
			t.Errorf("ErrorToEnvelope(%s): nil envelope", code)
			continue
		}
		if env.Retryable != want {
			t.Errorf("envelope[%s].retryable = %v; want %v", code, env.Retryable, want)
		}
	}
}
