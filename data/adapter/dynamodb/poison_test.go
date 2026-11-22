package dynamodb

import (
	"errors"
	"testing"
)

func TestPoison_BelowThreshold_NotPoisoned(t *testing.T) {
	t.Parallel()
	d := newDynamoPoison(0)
	for i := 0; i < 4; i++ {
		if d.Observe(errors.New("use of closed network connection")) {
			t.Fatalf("Observe %d tripped before threshold", i)
		}
	}
}

func TestPoison_AtThreshold_PoisonedVerdict(t *testing.T) {
	t.Parallel()
	d := newDynamoPoison(5)
	var tripped bool
	for i := 0; i < 5; i++ {
		tripped = d.Observe(errors.New("i/o timeout"))
	}
	if !tripped {
		t.Error("Observe did not trip at threshold")
	}
}

func TestPoison_NonPoisonErrorResetsCount(t *testing.T) {
	t.Parallel()
	d := newDynamoPoison(3)
	_ = d.Observe(errors.New("use of closed network connection"))
	_ = d.Observe(errors.New("i/o timeout"))
	_ = d.Observe(errors.New("E11000 duplicate key"))
	_ = d.Observe(errors.New("use of closed network connection"))
	if tripped := d.Observe(errors.New("use of closed network connection")); tripped {
		t.Error("non-poison error did not reset the streak")
	}
}

func TestPoison_SuccessResetsCount(t *testing.T) {
	t.Parallel()
	d := newDynamoPoison(3)
	_ = d.Observe(errors.New("i/o timeout"))
	_ = d.Observe(errors.New("i/o timeout"))
	d.Reset()
	if d.Observe(errors.New("i/o timeout")) {
		t.Error("first poison post-reset tripped")
	}
	if d.Observe(errors.New("i/o timeout")) {
		t.Error("second poison post-reset tripped")
	}
}

func TestPoison_NilError_NotPoison(t *testing.T) {
	t.Parallel()
	d := newDynamoPoison(3)
	for i := 0; i < 10; i++ {
		if d.Observe(nil) {
			t.Fatalf("Observe(nil) tripped at iteration %d", i)
		}
	}
}

func TestPoison_Classifier_NetworkErrorMessages(t *testing.T) {
	t.Parallel()
	cases := []string{
		"use of closed network connection",
		"i/o timeout",
		"endpoint unreachable",
		"connection refused",
		"connection reset by peer",
	}
	for _, msg := range cases {
		if !classifyDynamoPoison(errors.New(msg)) {
			t.Errorf("classifyDynamoPoison(%q) = false, want true", msg)
		}
	}
}

func TestPoison_Classifier_BenignErrors_NotPoison(t *testing.T) {
	t.Parallel()
	for _, msg := range []string{
		"ValidationException",
		"ConditionalCheckFailedException",
		"some unknown error",
	} {
		if classifyDynamoPoison(errors.New(msg)) {
			t.Errorf("classifyDynamoPoison(%q) = true, want false", msg)
		}
	}
}
