package abi

import (
	"errors"
	"fmt"
)

// Method values are stable wire IDs; never renumber.
type Method uint8

const (
	MethodInvalid      Method = 0
	MethodConnect      Method = 1
	MethodPing         Method = 2
	MethodHealthCheck  Method = 3
	MethodClose        Method = 4
	MethodIntrospect   Method = 5
	MethodQuery        Method = 6
	MethodMutate       Method = 7
	MethodCapabilities Method = 8
	MethodID           Method = 9
	MethodVersion      Method = 10
	// Stream, Transaction and Subscribe are invoked only if the guest advertises them in Capabilities.
	MethodStream      Method = 11
	MethodTransaction Method = 12
	MethodSubscribe   Method = 13
	// IDs above this up to 127 are reserved and currently invalid.
	maxAssignedMethod Method = 13
)

var methodNames = map[Method]string{
	MethodConnect:      "Connect",
	MethodPing:         "Ping",
	MethodHealthCheck:  "HealthCheck",
	MethodClose:        "Close",
	MethodIntrospect:   "Introspect",
	MethodQuery:        "Query",
	MethodMutate:       "Mutate",
	MethodCapabilities: "Capabilities",
	MethodID:           "ID",
	MethodVersion:      "Version",
	MethodStream:       "Stream",
	MethodTransaction:  "Transaction",
	MethodSubscribe:    "Subscribe",
}

var methodByName map[string]Method

func init() {
	methodByName = make(map[string]Method, len(methodNames))
	for m, name := range methodNames {
		methodByName[name] = m
	}
}

var ErrUnknownMethod = errors.New("abi: unknown method")

func (m Method) String() string {
	if name, ok := methodNames[m]; ok {
		return name
	}
	return fmt.Sprintf("Method%d", uint8(m))
}
func (m Method) Valid() bool {
	return m >= MethodConnect && m <= maxAssignedMethod
}
func ParseMethod(name string) (Method, error) {
	if m, ok := methodByName[name]; ok {
		return m, nil
	}
	return MethodInvalid, fmt.Errorf("%w: %q", ErrUnknownMethod, name)
}
