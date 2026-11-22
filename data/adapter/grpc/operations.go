package grpc

import (
	"sort"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/ericx057/supercluster-dataplane/data/adapter/core"
)

type OperationDescriptor struct {
	Spec   OperationSpec
	Method protoreflect.MethodDescriptor
	Input  protoreflect.MessageDescriptor
	Output protoreflect.MessageDescriptor
}

// Immutable after construction, so safe for concurrent use.
type OperationRegistry struct {
	byName map[string]*OperationDescriptor
	names  []string
}

func NewOperationRegistry(specs []OperationSpec, files *protoregistry.Files) (*OperationRegistry, error) {
	if files == nil {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_files_nil")
	}
	reg := &OperationRegistry{byName: make(map[string]*OperationDescriptor, len(specs))}
	for i := range specs {
		desc, err := resolveOperation(&specs[i], files)
		if err != nil {
			return nil, err
		}
		reg.byName[specs[i].Name] = desc
		reg.names = append(reg.names, specs[i].Name)
	}
	sort.Strings(reg.names)
	return reg, nil
}

func (r *OperationRegistry) Resolve(name string) (*OperationDescriptor, error) {
	if d, ok := r.byName[name]; ok {
		return d, nil
	}
	return nil, core.New(core.INVALID_QUERY, "grpc_operation_unknown: "+name)
}

func (r *OperationRegistry) Names() []string {
	out := make([]string, len(r.names))
	copy(out, r.names)
	return out
}

// Method before request type, so an unknown service path is not masked by a type mismatch.
func resolveOperation(spec *OperationSpec, files *protoregistry.Files) (*OperationDescriptor, error) {
	svcName, methodName, ok := splitMethodPath(spec.Method)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_method_invalid: "+spec.Name)
	}
	svcDesc := findService(files, svcName)
	if svcDesc == nil {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_method_not_found: "+spec.Name)
	}
	methodDesc := svcDesc.Methods().ByName(protoreflect.Name(methodName))
	if methodDesc == nil {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_method_not_found: "+spec.Name)
	}
	reqDesc, err := findMessage(files, spec.RequestMessage)
	if err != nil {
		return nil, err
	}
	if reqDesc.FullName() != methodDesc.Input().FullName() {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_request_type_mismatch: "+spec.Name)
	}
	return &OperationDescriptor{
		Spec:   *spec,
		Method: methodDesc,
		Input:  methodDesc.Input(),
		Output: methodDesc.Output(),
	}, nil
}

func splitMethodPath(path string) (svc, method string, ok bool) {
	if !strings.HasPrefix(path, "/") {
		return "", "", false
	}
	rest := path[1:]
	i := strings.LastIndex(rest, "/")
	if i <= 0 || i == len(rest)-1 {
		return "", "", false
	}
	return rest[:i], rest[i+1:], true
}

func findService(files *protoregistry.Files, serviceFullName string) protoreflect.ServiceDescriptor {
	var match protoreflect.ServiceDescriptor
	files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		services := fd.Services()
		for i := 0; i < services.Len(); i++ {
			s := services.Get(i)
			if string(s.FullName()) == serviceFullName {
				match = s
				return false
			}
		}
		return true
	})
	return match
}

func findMessage(files *protoregistry.Files, messageFullName string) (protoreflect.MessageDescriptor, error) {
	d, err := files.FindDescriptorByName(protoreflect.FullName(messageFullName))
	if err != nil {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_request_type_unknown: "+messageFullName)
	}
	md, ok := d.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, core.New(core.INVALID_QUERY, "grpc_operation_request_type_unknown: "+messageFullName)
	}
	return md, nil
}
