// Package faultinjection injects faults into a core.Adapter at named seam
// points (connect, query-start, query-mid, query-end, cancellation, close) and
// replays scenarios from YAML. The import path ends in fault-injection because
// Go identifiers cannot contain hyphens.
package faultinjection
