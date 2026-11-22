package mongodb

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestMongoPoisonClassify_NetworkError_Poison(t *testing.T) {
	t.Parallel()
	err := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	if !classifyMongoPoison(err) {
		t.Error("net.OpError must classify as poison")
	}
}

func TestMongoPoisonClassify_AuthExpired_Poison(t *testing.T) {
	t.Parallel()

	err := &mongoCodedErr{code: 18, msg: "Unauthorized"}
	if !classifyMongoPoison(err) {
		t.Error("auth-expired must classify as poison")
	}
}

func TestMongoPoisonClassify_ReplicaStepDown_Poison(t *testing.T) {
	t.Parallel()

	for _, code := range []int{10107, 13435, 13436} {
		err := &mongoCodedErr{code: code, msg: "NotWritablePrimary"}
		if !classifyMongoPoison(err) {
			t.Errorf("step-down code %d must classify as poison", code)
		}
	}
}

func TestMongoPoisonClassify_BenignError_NotPoison(t *testing.T) {
	t.Parallel()
	if classifyMongoPoison(errors.New("some_unknown_err")) {
		t.Error("benign error must NOT classify as poison")
	}
}

func TestMongoPoisonClassify_NilError_NotPoison(t *testing.T) {
	t.Parallel()
	if classifyMongoPoison(nil) {
		t.Error("nil error must NOT classify as poison")
	}
}

func TestMongoPoisonClassify_CtxCanceled_NotPoison(t *testing.T) {
	t.Parallel()
	if classifyMongoPoison(context.Canceled) {
		t.Error("ctx cancel must NOT classify as poison — it is caller-driven, not source-side")
	}
}

func TestMongoPoisonClassify_DuplicateKey_NotPoison(t *testing.T) {
	t.Parallel()
	err := &mongoCodedErr{code: 11000, msg: "E11000 duplicate key"}
	if classifyMongoPoison(err) {
		t.Error("duplicate-key must NOT classify as poison — it is data-driven, not pool-driven")
	}
}
