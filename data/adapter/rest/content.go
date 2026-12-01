package rest

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"sort"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type Codec interface {
	Encode(v any) ([]byte, error)
	Decode(raw []byte, v any) error
	ContentType() string
}

func codecFor(c ContentType) Codec {
	switch c {
	case ContentTypeXML:
		return NewXMLCodec()
	case ContentTypeForm:
		return NewFormCodec()
	default:
		return NewJSONCodec()
	}
}

type jsonCodec struct{}

func NewJSONCodec() Codec                      { return jsonCodec{} }
func (jsonCodec) Encode(v any) ([]byte, error) { return json.Marshal(v) }
func (jsonCodec) Decode(raw []byte, v any) error {
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, v)
}
func (jsonCodec) ContentType() string { return "application/json" }

type xmlCodec struct{}

func NewXMLCodec() Codec { return xmlCodec{} }

// Encode wraps map[string]any in a <root> element so the result is
// well-formed XML; non-map roots pass through encoding/xml unchanged.
func (xmlCodec) Encode(v any) ([]byte, error) {
	if m, ok := v.(map[string]any); ok {
		type pair struct {
			XMLName xml.Name
			Value   any `xml:",chardata"`
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b []byte
		b = append(b, "<root>"...)
		for _, k := range keys {
			if !validXMLName(k) {
				return nil, core.New(core.INVALID_QUERY, "rest_xml_invalid_element_name")
			}
			out, err := xml.Marshal(pair{XMLName: xml.Name{Local: k}, Value: m[k]})
			if err != nil {
				return nil, err
			}
			b = append(b, out...)
		}
		b = append(b, "</root>"...)
		return b, nil
	}
	return xml.Marshal(v)
}

func validXMLName(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if i > 0 && !isAlpha && !isDigit && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func (xmlCodec) Decode(raw []byte, v any) error {
	if len(raw) == 0 {
		return nil
	}
	return xml.Unmarshal(raw, v)
}
func (xmlCodec) ContentType() string { return "application/xml" }

type formCodec struct{}

func NewFormCodec() Codec { return formCodec{} }

func (formCodec) Encode(v any) ([]byte, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("rest_content_form_encode_requires_map")
	}
	vals := url.Values{}
	for k, val := range m {
		vals.Set(k, fmt.Sprintf("%v", val))
	}
	return []byte(vals.Encode()), nil
}

func (formCodec) Decode(raw []byte, v any) error {
	out, ok := v.(*map[string]any)
	if !ok {
		return errors.New("rest_content_form_decode_requires_map_pointer")
	}
	parsed, err := url.ParseQuery(string(raw))
	if err != nil {
		return err
	}
	res := make(map[string]any, len(parsed))
	for k, values := range parsed {
		if len(values) == 1 {
			res[k] = values[0]
		} else {
			res[k] = values
		}
	}
	*out = res
	return nil
}
func (formCodec) ContentType() string { return "application/x-www-form-urlencoded" }
