package main

import (
	"context"
	"fmt"
	"io"

	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// LoadReflectionDescriptors uses the gRPC server reflection protocol to fetch
// every advertised service and its transitive file dependencies.
func LoadReflectionDescriptors(
	ctx context.Context,
	conn reflectionv1.ServerReflectionClient,
) ([]*descriptorpb.FileDescriptorProto, error) {
	stream, err := conn.ServerReflectionInfo(ctx)
	if err != nil {
		return nil, fmt.Errorf("open server reflection stream: %w", err)
	}
	defer stream.CloseSend()

	if err := stream.Send(&reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{
			ListServices: "",
		},
	}); err != nil {
		return nil, fmt.Errorf("list reflected services: %w", err)
	}

	listResponse, err := stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("receive reflected service list: %w", err)
	}
	if errorResponse := listResponse.GetErrorResponse(); errorResponse != nil {
		return nil, fmt.Errorf(
			"server reflection list failed: %s (code %d)",
			errorResponse.GetErrorMessage(),
			errorResponse.GetErrorCode(),
		)
	}
	services := listResponse.GetListServicesResponse()
	if services == nil {
		return nil, fmt.Errorf("server reflection returned an unexpected list response")
	}

	var files []*descriptorpb.FileDescriptorProto
	for _, service := range services.GetService() {
		if err := stream.Send(&reflectionv1.ServerReflectionRequest{
			MessageRequest: &reflectionv1.ServerReflectionRequest_FileContainingSymbol{
				FileContainingSymbol: service.GetName(),
			},
		}); err != nil {
			return nil, fmt.Errorf("request descriptor for service %q: %w", service.GetName(), err)
		}

		response, err := stream.Recv()
		if err == io.EOF {
			return nil, fmt.Errorf("server reflection closed while resolving %q", service.GetName())
		}
		if err != nil {
			return nil, fmt.Errorf("receive descriptor for service %q: %w", service.GetName(), err)
		}
		if errorResponse := response.GetErrorResponse(); errorResponse != nil {
			return nil, fmt.Errorf(
				"server reflection could not resolve %q: %s (code %d)",
				service.GetName(),
				errorResponse.GetErrorMessage(),
				errorResponse.GetErrorCode(),
			)
		}
		descriptorResponse := response.GetFileDescriptorResponse()
		if descriptorResponse == nil {
			return nil, fmt.Errorf("server reflection returned an unexpected descriptor response for %q", service.GetName())
		}
		for _, encoded := range descriptorResponse.GetFileDescriptorProto() {
			file := &descriptorpb.FileDescriptorProto{}
			if err := proto.Unmarshal(encoded, file); err != nil {
				return nil, fmt.Errorf("decode reflected descriptor for %q: %w", service.GetName(), err)
			}
			files = append(files, file)
		}
	}
	return files, nil
}
