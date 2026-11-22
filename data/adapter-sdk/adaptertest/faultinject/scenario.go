package faultinject

import (
	private "github.com/ericx057/supercluster-dataplane/tests/data/fault-injection"
)

type Scenario = private.Scenario

type Step = private.Step

// LoadScenario parses YAML of the form:
//
//	name: my-scenario
//	description: one-line summary
//	steps:
//	  - seam: connect
//	    action: error
//	    error_code: SOURCE_UNAVAILABLE
//	    message: synthetic_connect_fail
//	    times: 1
var LoadScenario = private.LoadScenario

// ApplyScenario resets h, then registers every Step in declaration order.
var ApplyScenario = private.ApplyScenario
