package main

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// Registry is an immutable collection of protobuf descriptors. It implements
// the resolver interfaces used by protojson and protodesc.
type Registry struct {
	files    *protoregistry.Files
	services map[protoreflect.FullName]protoreflect.ServiceDescriptor
}

// NewRegistry builds a registry from file descriptors and all their imports.
func NewRegistry(fileProtos []*descriptorpb.FileDescriptorProto) (*Registry, error) {
	unique := make(map[string]*descriptorpb.FileDescriptorProto, len(fileProtos))
	for _, file := range fileProtos {
		if file == nil {
			return nil, fmt.Errorf("nil file descriptor")
		}
		path := file.GetName()
		if path == "" {
			return nil, fmt.Errorf("file descriptor has no name")
		}
		if previous, ok := unique[path]; ok {
			if !sameFileDescriptor(previous, file) {
				return nil, fmt.Errorf("conflicting descriptors for %q", path)
			}
			continue
		}
		unique[path] = file
	}

	set := &descriptorpb.FileDescriptorSet{
		File: make([]*descriptorpb.FileDescriptorProto, 0, len(unique)),
	}
	for _, file := range unique {
		set.File = append(set.File, file)
	}

	files, err := protodesc.NewFiles(set)
	if err != nil {
		return nil, fmt.Errorf("resolve descriptors: %w", err)
	}

	registry := &Registry{
		files:    files,
		services: make(map[protoreflect.FullName]protoreflect.ServiceDescriptor),
	}
	files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		services := file.Services()
		for i := 0; i < services.Len(); i++ {
			service := services.Get(i)
			registry.services[service.FullName()] = service
		}
		return true
	})
	return registry, nil
}

func sameFileDescriptor(a, b *descriptorpb.FileDescriptorProto) bool {
	if proto.Equal(a, b) {
		return true
	}
	// Source locations do not change the schema. Reflection commonly omits
	// them while protoc includes them in descriptor sets.
	a = proto.Clone(a).(*descriptorpb.FileDescriptorProto)
	b = proto.Clone(b).(*descriptorpb.FileDescriptorProto)
	a.SourceCodeInfo = nil
	b.SourceCodeInfo = nil
	return proto.Equal(a, b)
}

// LoadFileDescriptorSet reads a FileDescriptorSet produced by protoc
// --descriptor_set_out. Include imports in the set unless this registry already
// contains them.
func LoadFileDescriptorSet(path string) ([]*descriptorpb.FileDescriptorProto, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read descriptor set %q: %w", path, err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(data, &set); err != nil {
		return nil, fmt.Errorf("decode descriptor set %q: %w", path, err)
	}
	return set.File, nil
}

func (r *Registry) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	return r.files.FindFileByPath(path)
}

func (r *Registry) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	return r.files.FindDescriptorByName(name)
}

func (r *Registry) FindMessageByName(name protoreflect.FullName) (protoreflect.MessageType, error) {
	descriptor, err := r.files.FindDescriptorByName(name)
	if err != nil {
		return nil, err
	}
	message, ok := descriptor.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, protoregistry.NotFound
	}
	return dynamicpb.NewMessageType(message), nil
}

func (r *Registry) FindMessageByURL(url string) (protoreflect.MessageType, error) {
	name := url
	if slash := strings.LastIndexByte(name, '/'); slash >= 0 {
		name = name[slash+1:]
	}
	return r.FindMessageByName(protoreflect.FullName(name))
}

func (r *Registry) FindExtensionByName(name protoreflect.FullName) (protoreflect.ExtensionType, error) {
	descriptor, err := r.files.FindDescriptorByName(name)
	if err != nil {
		return nil, err
	}
	extension, ok := descriptor.(protoreflect.ExtensionDescriptor)
	if !ok {
		return nil, protoregistry.NotFound
	}
	return dynamicpb.NewExtensionType(extension), nil
}

func (r *Registry) FindExtensionByNumber(
	message protoreflect.FullName,
	number protoreflect.FieldNumber,
) (protoreflect.ExtensionType, error) {
	var found protoreflect.ExtensionDescriptor
	r.files.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		found = findExtensionByNumberInFile(file, message, number)
		return found == nil
	})
	if found == nil {
		return nil, protoregistry.NotFound
	}
	return dynamicpb.NewExtensionType(found), nil
}

func findExtensionByNumberInFile(
	file protoreflect.FileDescriptor,
	message protoreflect.FullName,
	number protoreflect.FieldNumber,
) protoreflect.ExtensionDescriptor {
	extensions := file.Extensions()
	for i := 0; i < extensions.Len(); i++ {
		extension := extensions.Get(i)
		if extension.ContainingMessage().FullName() == message && extension.Number() == number {
			return extension
		}
	}
	messages := file.Messages()
	for i := 0; i < messages.Len(); i++ {
		if extension := findExtensionByNumberInMessage(messages.Get(i), message, number); extension != nil {
			return extension
		}
	}
	return nil
}

func findExtensionByNumberInMessage(
	message protoreflect.MessageDescriptor,
	extendee protoreflect.FullName,
	number protoreflect.FieldNumber,
) protoreflect.ExtensionDescriptor {
	extensions := message.Extensions()
	for i := 0; i < extensions.Len(); i++ {
		extension := extensions.Get(i)
		if extension.ContainingMessage().FullName() == extendee && extension.Number() == number {
			return extension
		}
	}
	nested := message.Messages()
	for i := 0; i < nested.Len(); i++ {
		if extension := findExtensionByNumberInMessage(nested.Get(i), extendee, number); extension != nil {
			return extension
		}
	}
	return nil
}

// Method resolves a gRPC path such as /package.Service/Method.
func (r *Registry) Method(path string) (protoreflect.MethodDescriptor, error) {
	if !strings.HasPrefix(path, "/") {
		return nil, fmt.Errorf("method path %q must start with '/'", path)
	}
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return nil, fmt.Errorf("method path %q must have the form /package.Service/Method", path)
	}
	service, ok := r.services[protoreflect.FullName(parts[0])]
	if !ok {
		return nil, fmt.Errorf("service %q not found", parts[0])
	}
	method := service.Methods().ByName(protoreflect.Name(parts[1]))
	if method == nil {
		return nil, fmt.Errorf("method %q not found in service %q", parts[1], parts[0])
	}
	return method, nil
}

type MethodInfo struct {
	Name            string `json:"name"`
	FullMethod      string `json:"full_method"`
	Input           string `json:"input"`
	Output          string `json:"output"`
	ClientStreaming bool   `json:"client_streaming"`
	ServerStreaming bool   `json:"server_streaming"`
}

type ServiceInfo struct {
	Name    string       `json:"name"`
	Methods []MethodInfo `json:"methods"`
}

func (r *Registry) Services() []ServiceInfo {
	names := make([]string, 0, len(r.services))
	for name := range r.services {
		names = append(names, string(name))
	}
	sort.Strings(names)

	services := make([]ServiceInfo, 0, len(names))
	for _, name := range names {
		service := r.services[protoreflect.FullName(name)]
		info := ServiceInfo{Name: name}
		methods := service.Methods()
		for i := 0; i < methods.Len(); i++ {
			method := methods.Get(i)
			info.Methods = append(info.Methods, MethodInfo{
				Name:            string(method.Name()),
				FullMethod:      "/" + name + "/" + string(method.Name()),
				Input:           string(method.Input().FullName()),
				Output:          string(method.Output().FullName()),
				ClientStreaming: method.IsStreamingClient(),
				ServerStreaming: method.IsStreamingServer(),
			})
		}
		services = append(services, info)
	}
	return services
}
