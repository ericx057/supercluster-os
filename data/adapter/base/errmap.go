package base

import (
	"errors"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Translator func(err error) (core.ErrorCode, bool)

// ErrMap is the registry. The zero value is unusable; use NewErrMap.
type ErrMap struct {
	translators []Translator
	messages    []MessageTranslator
}

// MessageTranslator supplies a static surface message; it must never return driver text.
type MessageTranslator func(err error) (string, bool)

func (m *ErrMap) RegisterMessage(t MessageTranslator) {
	if t != nil {
		m.messages = append(m.messages, t)
	}
}

func NewErrMap() *ErrMap { return &ErrMap{} }

// Register appends a translator; earlier registrations have priority.
func (m *ErrMap) Register(t Translator) {
	if t == nil {
		return
	}
	m.translators = append(m.translators, t)
}

func (m *ErrMap) Translate(err error) core.ErrorCode {
	if err == nil {
		return core.OK
	}
	for _, t := range m.translators {
		if c, ok := t(err); ok {
			return c
		}
	}
	return core.INTERNAL_ERROR
}

// WrapTranslate never puts native error text on the surface; an existing *core.Error is returned unchanged.
func (m *ErrMap) WrapTranslate(err error) *core.Error {
	if err == nil {
		return nil
	}
	var ce *core.Error
	if errors.As(err, &ce) {
		if direct, ok := err.(*core.Error); ok {
			return direct
		}
		return ce
	}
	out := core.Wrap(m.Translate(err), err)
	for _, t := range m.messages {
		if msg, ok := t(err); ok {
			out.Message = msg
			break
		}
	}
	return out
}
