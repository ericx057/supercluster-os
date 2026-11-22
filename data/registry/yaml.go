package registry

import (
	"bytes"

	"gopkg.in/yaml.v3"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

func DecodeSource(data []byte) (Source, error) {
	var s Source
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return Source{}, core.Wrap(core.INVALID_QUERY, err, core.Field{Key: "stage", Value: "yaml_decode"})
	}
	if err := s.Validate(); err != nil {
		return Source{}, err
	}
	return s, nil
}

func EncodeSource(s Source) ([]byte, error) {
	b, err := yaml.Marshal(s)
	if err != nil {
		return nil, core.Wrap(core.INTERNAL_ERROR, err, core.Field{Key: "stage", Value: "yaml_encode"})
	}
	return b, nil
}
