package faultinject

import (
	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

type Action = private.Action

// Integer values are wire-stable.
const (
	ActionUnspecified Action = private.ActionUnspecified
	ActionPass        Action = private.ActionPass
	ActionError       Action = private.ActionError
	ActionPanic       Action = private.ActionPanic
	ActionDelay       Action = private.ActionDelay
	ActionCancel      Action = private.ActionCancel
)

var ErrInvalidAction = private.ErrInvalidAction

var ParseAction = private.ParseAction

type Injector = private.Injector

// SeamInfo carries metadata only, never row values.
type SeamInfo = private.SeamInfo
