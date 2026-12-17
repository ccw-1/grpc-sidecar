// Command greeter-server is a small reflection-enabled gRPC server for the C
// sidecar demo. It builds its descriptors at runtime so the demo does not need
// protoc or generated Go stubs.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

var (
	helloRequest protoreflect.MessageDescriptor
	helloReply   protoreflect.MessageDescriptor
	watchRequest protoreflect.MessageDescriptor
)

func main() {
	listen := flag.String("listen", "127.0.0.1:50051", "TCP listen address")
	flag.Parse()

	if err := registerDescriptors(); err != nil {
		log.Fatalf("register descriptors: %v", err)
	}

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}

	server := grpc.NewServer()
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "demo.Greeter",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "SayHello",
			Handler:    sayHello,
		}},
		Streams: []grpc.StreamDesc{{
			StreamName:    "Watch",
			Handler:       watch,
			ServerStreams: true,
		}},
		Metadata: "greeter.proto",
	}, struct{}{})
	reflection.Register(server)

	log.Printf("greeter server listening on %s", *listen)
	if err := server.Serve(listener); err != nil {
		log.Fatalf("serve: %v", err)
	}
}

func registerDescriptors() error {
	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	stringType := descriptorpb.FieldDescriptorProto_TYPE_STRING
	int32Type := descriptorpb.FieldDescriptorProto_TYPE_INT32

	file := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("greeter.proto"),
		Package: proto.String("demo"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("HelloRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{{
					Name:     proto.String("name"),
					Number:   proto.Int32(1),
					Label:    &optional,
					Type:     &stringType,
					JsonName: proto.String("name"),
				}},
			},
			{
				Name: proto.String("HelloReply"),
				Field: []*descriptorpb.FieldDescriptorProto{{
					Name:     proto.String("message"),
					Number:   proto.Int32(1),
					Label:    &optional,
					Type:     &stringType,
					JsonName: proto.String("message"),
				}},
			},
			{
				Name: proto.String("WatchRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("name"),
						Number:   proto.Int32(1),
						Label:    &optional,
						Type:     &stringType,
						JsonName: proto.String("name"),
					},
					{
						Name:     proto.String("count"),
						Number:   proto.Int32(2),
						Label:    &optional,
						Type:     &int32Type,
						JsonName: proto.String("count"),
					},
				},
			},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("Greeter"),
			Method: []*descriptorpb.MethodDescriptorProto{
				{
					Name:       proto.String("SayHello"),
					InputType:  proto.String(".demo.HelloRequest"),
					OutputType: proto.String(".demo.HelloReply"),
				},
				{
					Name:            proto.String("Watch"),
					InputType:       proto.String(".demo.WatchRequest"),
					OutputType:      proto.String(".demo.HelloReply"),
					ServerStreaming: proto.Bool(true),
				},
			},
		}},
	}

	descriptor, err := protodesc.NewFile(file, nil)
	if err != nil {
		return err
	}
	if err := protoregistry.GlobalFiles.RegisterFile(descriptor); err != nil {
		return err
	}

	messages := descriptor.Messages()
	helloRequest = messages.ByName("HelloRequest")
	helloReply = messages.ByName("HelloReply")
	watchRequest = messages.ByName("WatchRequest")
	if helloRequest == nil || helloReply == nil || watchRequest == nil {
		return fmt.Errorf("demo descriptors are incomplete")
	}
	return nil
}

func sayHello(
	_ any,
	_ context.Context,
	decode func(any) error,
	_ grpc.UnaryServerInterceptor,
) (any, error) {
	request := dynamicpb.NewMessage(helloRequest)
	if err := decode(request); err != nil {
		return nil, err
	}
	name := request.Get(request.Descriptor().Fields().ByName("name")).String()
	if name == "" {
		name = "world"
	}
	reply := dynamicpb.NewMessage(helloReply)
	setString(reply, "message", fmt.Sprintf("Hello, %s!", name))
	return reply, nil
}

func watch(_ any, stream grpc.ServerStream) error {
	request := dynamicpb.NewMessage(watchRequest)
	if err := stream.RecvMsg(request); err != nil {
		return err
	}
	name := request.Get(request.Descriptor().Fields().ByName("name")).String()
	if name == "" {
		name = "world"
	}
	count := int(request.Get(request.Descriptor().Fields().ByName("count")).Int())
	if count <= 0 {
		count = 3
	}
	if count > 10 {
		count = 10
	}

	for i := 1; i <= count; i++ {
		reply := dynamicpb.NewMessage(helloReply)
		setString(reply, "message", fmt.Sprintf("Hello, %s! (%d/%d)", name, i, count))
		if err := stream.SendMsg(reply); err != nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil
}

func setString(message *dynamicpb.Message, field protoreflect.Name, value string) {
	message.Set(message.Descriptor().Fields().ByName(field), protoreflect.ValueOfString(value))
}
