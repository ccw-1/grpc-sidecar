package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

const testService = "sidecar.test.Echo"

func testFileDescriptor(t *testing.T) *descriptorpb.FileDescriptorProto {
	t.Helper()
	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	stringType := descriptorpb.FieldDescriptorProto_TYPE_STRING
	return &descriptorpb.FileDescriptorProto{
		Name:    proto.String("sidecar_test.proto"),
		Package: proto.String("sidecar.test"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("EchoRequest"),
				Field: []*descriptorpb.FieldDescriptorProto{{
					Name:     proto.String("text"),
					Number:   proto.Int32(1),
					Label:    &optional,
					Type:     &stringType,
					JsonName: proto.String("text"),
				}},
			},
			{
				Name: proto.String("EchoResponse"),
				Field: []*descriptorpb.FieldDescriptorProto{{
					Name:     proto.String("text"),
					Number:   proto.Int32(1),
					Label:    &optional,
					Type:     &stringType,
					JsonName: proto.String("text"),
				}},
			},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{
			Name: proto.String("Echo"),
			Method: []*descriptorpb.MethodDescriptorProto{
				{
					Name:       proto.String("Unary"),
					InputType:  proto.String(".sidecar.test.EchoRequest"),
					OutputType: proto.String(".sidecar.test.EchoResponse"),
				},
				{
					Name:            proto.String("ClientStream"),
					InputType:       proto.String(".sidecar.test.EchoRequest"),
					OutputType:      proto.String(".sidecar.test.EchoResponse"),
					ClientStreaming: proto.Bool(true),
				},
				{
					Name:            proto.String("ServerStream"),
					InputType:       proto.String(".sidecar.test.EchoRequest"),
					OutputType:      proto.String(".sidecar.test.EchoResponse"),
					ServerStreaming: proto.Bool(true),
				},
				{
					Name:            proto.String("Bidi"),
					InputType:       proto.String(".sidecar.test.EchoRequest"),
					OutputType:      proto.String(".sidecar.test.EchoResponse"),
					ClientStreaming: proto.Bool(true),
					ServerStreaming: proto.Bool(true),
				},
			},
		}},
	}
}

func testRegistry(t *testing.T) *Registry {
	t.Helper()
	registry, err := NewRegistry([]*descriptorpb.FileDescriptorProto{testFileDescriptor(t)})
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return registry
}

func messageText(message protoreflect.Message) string {
	field := message.Descriptor().Fields().ByName("text")
	return message.Get(field).String()
}

func setMessageText(message protoreflect.Message, text string) {
	field := message.Descriptor().Fields().ByName("text")
	message.Set(field, protoreflect.ValueOfString(text))
}

func testGRPCServer(t *testing.T, registry *Registry) (*grpc.ClientConn, func()) {
	t.Helper()
	listener := bufconn.Listen(4 << 20)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		path, ok := grpc.MethodFromServerStream(stream)
		if !ok {
			return status.Error(codes.Internal, "missing method")
		}
		method, err := registry.Method(path)
		if err != nil {
			return status.Error(codes.Unimplemented, err.Error())
		}
		_ = stream.SetHeader(metadata.Pairs("x-test-header", "present"))
		stream.SetTrailer(metadata.Pairs("x-test-trailer", "done"))

		receive := func() (protoreflect.Message, error) {
			message := dynamicpb.NewMessage(method.Input())
			if err := stream.RecvMsg(message); err != nil {
				return nil, err
			}
			return message.ProtoReflect(), nil
		}
		send := func(text string) error {
			message := dynamicpb.NewMessage(method.Output())
			setMessageText(message.ProtoReflect(), text)
			return stream.SendMsg(message)
		}

		switch method.Name() {
		case "Unary":
			request, err := receive()
			if err != nil {
				return err
			}
			text := messageText(request)
			if text == "fail" {
				return status.Error(codes.InvalidArgument, "requested failure")
			}
			return send(strings.ToUpper(text))
		case "ClientStream":
			var parts []string
			for {
				request, err := receive()
				if err == io.EOF {
					return send(strings.Join(parts, ","))
				}
				if err != nil {
					return err
				}
				parts = append(parts, messageText(request))
			}
		case "ServerStream":
			request, err := receive()
			if err != nil {
				return err
			}
			for i := 0; i < 3; i++ {
				if err := send(fmt.Sprintf("%s-%d", messageText(request), i)); err != nil {
					return err
				}
			}
			return nil
		case "Bidi":
			for {
				request, err := receive()
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				if err := send(strings.ToUpper(messageText(request))); err != nil {
					return err
				}
			}
		default:
			return status.Errorf(codes.Unimplemented, "unknown test method %s", method.Name())
		}
	}))
	go func() {
		_ = server.Serve(listener)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		server.Stop()
		listener.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}
	cleanup := func() {
		conn.Close()
		server.Stop()
		listener.Close()
	}
	return conn, cleanup
}

type protocolClient struct {
	t       *testing.T
	stdin   *io.PipeWriter
	decoder *json.Decoder
	done    chan error
}

func startProtocolClient(t *testing.T, conn *grpc.ClientConn, registry *Registry) *protocolClient {
	t.Helper()
	stdinReader, stdinWriter := io.Pipe()
	stdoutReader, stdoutWriter := io.Pipe()
	session := NewSession(conn, registry, SessionConfig{})
	done := make(chan error, 1)
	go func() {
		done <- session.Run(context.Background(), stdinReader, stdoutWriter)
		stdoutWriter.Close()
	}()

	client := &protocolClient{
		t:       t,
		stdin:   stdinWriter,
		decoder: json.NewDecoder(bufio.NewReader(stdoutReader)),
		done:    done,
	}
	ready := client.next(t)
	if ready.Type != "ready" {
		t.Fatalf("first frame = %q, want ready", ready.Type)
	}
	if len(ready.Services) != 1 || ready.Services[0].Name != testService {
		t.Fatalf("ready services = %+v", ready.Services)
	}
	return client
}

func (c *protocolClient) send(t *testing.T, request Request) {
	t.Helper()
	request.Version = ProtocolVersion
	if err := json.NewEncoder(c.stdin).Encode(request); err != nil {
		t.Fatalf("send request: %v", err)
	}
}

func (c *protocolClient) next(t *testing.T) Response {
	t.Helper()
	type result struct {
		response Response
		err      error
	}
	resultChannel := make(chan result, 1)
	go func() {
		var response Response
		err := c.decoder.Decode(&response)
		resultChannel <- result{response: response, err: err}
	}()
	select {
	case result := <-resultChannel:
		if result.err != nil {
			t.Fatalf("decode response: %v", result.err)
		}
		return result.response
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for protocol response")
		return Response{}
	}
}

func (c *protocolClient) nextType(t *testing.T, frameType string) Response {
	t.Helper()
	for {
		response := c.next(t)
		if response.Type == frameType {
			return response
		}
	}
}

func (c *protocolClient) close() {
	c.stdin.Close()
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
		c.t.Error("session did not stop")
	}
}

func TestUnaryCallAndStatus(t *testing.T) {
	registry := testRegistry(t)
	conn, cleanup := testGRPCServer(t, registry)
	defer cleanup()
	client := startProtocolClient(t, conn, registry)
	defer client.close()

	client.send(t, Request{
		ID:     "u1",
		Type:   "call",
		Method: "/" + testService + "/Unary",
		Body:   json.RawMessage(`{"text":"hello"}`),
	})
	headers := client.nextType(t, "headers")
	if headers.Metadata["x-test-header"][0] != "present" {
		t.Fatalf("headers = %+v", headers.Metadata)
	}
	message := client.nextType(t, "message")
	if string(message.Body) != `{"text":"HELLO"}` {
		t.Fatalf("body = %s", message.Body)
	}
	end := client.nextType(t, "end")
	if end.Status.Code != "OK" {
		t.Fatalf("status = %+v", end.Status)
	}
	if end.Metadata["x-test-trailer"][0] != "done" {
		t.Fatalf("trailers = %+v", end.Metadata)
	}

	client.send(t, Request{
		ID:     "u2",
		Type:   "call",
		Method: "/" + testService + "/Unary",
		Body:   json.RawMessage(`{"text":"fail"}`),
	})
	end = client.nextType(t, "end")
	if end.Status.Code != "INVALID_ARGUMENT" || end.Status.Message != "requested failure" {
		t.Fatalf("status = %+v", end.Status)
	}
}

func TestServerStreaming(t *testing.T) {
	registry := testRegistry(t)
	conn, cleanup := testGRPCServer(t, registry)
	defer cleanup()
	client := startProtocolClient(t, conn, registry)
	defer client.close()

	client.send(t, Request{ID: "s1", Type: "open", Method: "/" + testService + "/ServerStream"})
	if opened := client.nextType(t, "opened"); opened.ID != "s1" {
		t.Fatalf("opened = %+v", opened)
	}
	client.send(t, Request{ID: "s1", Type: "send", Body: json.RawMessage(`{"text":"x"}`)})
	client.send(t, Request{ID: "s1", Type: "close"})

	var bodies []string
	for {
		response := client.next(t)
		switch response.Type {
		case "message":
			bodies = append(bodies, string(response.Body))
		case "end":
			if response.Status.Code != "OK" {
				t.Fatalf("status = %+v", response.Status)
			}
			if len(bodies) != 3 {
				t.Fatalf("messages = %v", bodies)
			}
			return
		}
	}
}

func TestClientStreaming(t *testing.T) {
	registry := testRegistry(t)
	conn, cleanup := testGRPCServer(t, registry)
	defer cleanup()
	client := startProtocolClient(t, conn, registry)
	defer client.close()

	client.send(t, Request{ID: "c1", Type: "open", Method: "/" + testService + "/ClientStream"})
	client.nextType(t, "opened")
	for _, text := range []string{"a", "b", "c"} {
		body, _ := json.Marshal(map[string]string{"text": text})
		client.send(t, Request{ID: "c1", Type: "send", Body: body})
	}
	client.send(t, Request{ID: "c1", Type: "close"})
	message := client.nextType(t, "message")
	if string(message.Body) != `{"text":"a,b,c"}` {
		t.Fatalf("body = %s", message.Body)
	}
	if end := client.nextType(t, "end"); end.Status.Code != "OK" {
		t.Fatalf("status = %+v", end.Status)
	}
}

func TestBidiStreamingAndPing(t *testing.T) {
	registry := testRegistry(t)
	conn, cleanup := testGRPCServer(t, registry)
	defer cleanup()
	client := startProtocolClient(t, conn, registry)
	defer client.close()

	client.send(t, Request{ID: "p1", Type: "ping"})
	if pong := client.nextType(t, "pong"); pong.ID != "p1" {
		t.Fatalf("pong = %+v", pong)
	}

	client.send(t, Request{ID: "b1", Type: "open", Method: "/" + testService + "/Bidi"})
	client.nextType(t, "opened")
	client.send(t, Request{ID: "b1", Type: "send", Body: json.RawMessage(`{"text":"one"}`)})
	client.send(t, Request{ID: "b1", Type: "send", Body: json.RawMessage(`{"text":"two"}`)})
	client.send(t, Request{ID: "b1", Type: "close"})

	var bodies []string
	for {
		response := client.next(t)
		switch response.Type {
		case "message":
			bodies = append(bodies, string(response.Body))
		case "end":
			if response.Status.Code != "OK" {
				t.Fatalf("status = %+v", response.Status)
			}
			if strings.Join(bodies, ",") != `{"text":"ONE"},{"text":"TWO"}` {
				t.Fatalf("messages = %v", bodies)
			}
			return
		}
	}
}
