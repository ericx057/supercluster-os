package faultinject

import (
	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

type SeamPoint = private.SeamPoint

// Integer values are wire-stable; YAML scenarios use the String form.
const (
	SeamUnspecified  SeamPoint = private.SeamUnspecified
	SeamConnect      SeamPoint = private.SeamConnect
	SeamQueryStart   SeamPoint = private.SeamQueryStart
	SeamQueryMid     SeamPoint = private.SeamQueryMid
	SeamQueryEnd     SeamPoint = private.SeamQueryEnd
	SeamCancellation SeamPoint = private.SeamCancellation
	SeamClose        SeamPoint = private.SeamClose
)

var ErrInvalidSeam = private.ErrInvalidSeam

var ParseSeamPoint = private.ParseSeamPoint
