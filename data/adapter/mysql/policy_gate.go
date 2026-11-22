package mysql

import (
	"context"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
	"github.com/ericx057/supercluster-dataplane/data/policy"
)

func (a *MySQLAdapter) runGate(ctx context.Context, verb policy.Verb, table string) (bool, *core.Error) {
	if a.cfg.Gate == nil {
		return true, nil
	}
	op := policy.Operation{Verb: verb, Source: a.cfg.PolicySource, Table: table}
	res := a.cfg.Gate.Check(ctx, policy.AdapterRequest{Op: op, Caller: a.cfg.PolicyCaller})
	if !res.Allow {
		return false, res.Err
	}
	return true, nil
}
