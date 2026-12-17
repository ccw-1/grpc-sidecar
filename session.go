package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type SessionConfig struct {
	MaxFrameBytes      int
	MaxMessageBytes    int
	MaxConcurrentCalls int
	EmitUnpopulated    bool
	UseProtoNames      bool
}

func (c *SessionConfig) setDefaults() {
	if c.MaxFrameBytes <= 0 {
		c.MaxFrameBytes = 16 << 20
	}
	if c.MaxMessageBytes <= 0 {
		c.MaxMessageBytes = 16 << 20
	}
	if c.MaxConcurrentCalls <= 0 {
		c.MaxConcurrentCalls = 256
	}
}

type callState struct {
	id     string
	method protoreflect.MethodDescriptor
	cancel context.CancelFunc
	stream grpc.ClientStream

	mu         sync.Mutex
	sendClosed bool
}

type Session struct {
	conn     *grpc.ClientConn
	registry *Registry
	config   SessionConfig

	ctx    context.Context
	cancel context.CancelFunc

	outputMu sync.Mutex
	encoder  *json.Encoder

	callsMu sync.Mutex
	calls   map[string]*callState
	wg      sync.WaitGroup
}

func NewSession(conn *grpc.ClientConn, registry *Registry, config SessionConfig) *Session {
	config.setDefaults()
	return &Session{
		conn:     conn,
		registry: registry,
		config:   config,
		calls:    make(map[string]*callState),
	}
}

// Run serves one JSON Lines protocol session. It returns when stdin reaches
// EOF, a fatal framing error occurs, or the context is canceled.
func (s *Session) Run(ctx context.Context, input io.Reader, output io.Writer) error {
	s.ctx, s.cancel = context.WithCancel(ctx)
	defer s.cancel()
	s.encoder = json.NewEncoder(output)

	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-s.ctx.Done():
			if closer, ok := input.(io.Closer); ok {
				_ = closer.Close()
			}
		case <-done:
		}
	}()

	if err := s.emit(Response{
		Type:     "ready",
		Protocol: ProtocolName,
		PID:      os.Getpid(),
		Services: s.registry.Services(),
	}); err != nil {
		return err
	}

	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64*1024), s.config.MaxFrameBytes)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		var request Request
		if err := json.Unmarshal(line, &request); err != nil {
			if emitErr := s.emitError("", "invalid_json", err.Error()); emitErr != nil {
				return emitErr
			}
			continue
		}
		if err := s.handleRequest(request); err != nil {
			s.cancelAll()
			s.wg.Wait()
			return err
		}
	}

	s.cancelAll()
	s.wg.Wait()
	if err := scanner.Err(); err != nil {
		if s.ctx.Err() != nil {
			return nil
		}
		_ = s.emitError("", "frame_error", err.Error())
		return fmt.Errorf("read protocol frame: %w", err)
	}
	return nil
}

func (s *Session) handleRequest(request Request) error {
	if request.Version != ProtocolVersion {
		return s.emitError(request.ID, "invalid_version", "v must be 1")
	}
	if request.ID == "" {
		return s.emitError("", "invalid_request", "id must be a non-empty string")
	}

	switch request.Type {
	case "ping":
		return s.emit(Response{Type: "pong", ID: request.ID})
	case "call":
		return s.startUnary(request)
	case "open":
		return s.openStream(request)
	case "send":
		return s.sendMessage(request)
	case "close":
		return s.closeSend(request)
	case "cancel":
		if !s.cancelCall(request.ID) {
			return s.emitError(request.ID, "unknown_id", "no open call has this id")
		}
		return nil
	default:
		return s.emitError(request.ID, "unknown_type", fmt.Sprintf("unknown request type %q", request.Type))
	}
}

func (s *Session) startUnary(request Request) error {
	method, err := s.registry.Method(request.Method)
	if err != nil {
		return s.emitError(request.ID, "method_not_found", err.Error())
	}
	if method.IsStreamingClient() || method.IsStreamingServer() {
		return s.emitError(request.ID, "method_not_unary", "use open, send, and close for streaming methods")
	}
	md, err := metadataFromJSON(request.Metadata)
	if err != nil {
		return s.emitError(request.ID, "invalid_metadata", err.Error())
	}

	ctx, cancel := s.callContext(request.TimeoutMS)
	call := &callState{id: request.ID, method: method, cancel: cancel}
	if err := s.addCall(call); err != nil {
		cancel()
		return s.emitError(request.ID, "call_rejected", err.Error())
	}

	s.wg.Add(1)
	go s.runUnary(ctx, call, request.Body, md)
	return nil
}

func (s *Session) runUnary(
	ctx context.Context,
	call *callState,
	body json.RawMessage,
	md metadata.MD,
) {
	defer s.wg.Done()
	defer s.removeCall(call)

	requestMessage := dynamicpb.NewMessage(call.method.Input())
	if err := s.unmarshalBody(body, requestMessage); err != nil {
		_ = s.emitError(call.id, "invalid_message", err.Error())
		return
	}
	responseMessage := dynamicpb.NewMessage(call.method.Output())

	var header metadata.MD
	var trailer metadata.MD
	err := s.conn.Invoke(
		metadata.NewOutgoingContext(ctx, md),
		"/"+string(call.method.Parent().FullName())+"/"+string(call.method.Name()),
		requestMessage,
		responseMessage,
		grpc.Header(&header),
		grpc.Trailer(&trailer),
		grpc.MaxCallRecvMsgSize(s.config.MaxMessageBytes),
		grpc.MaxCallSendMsgSize(s.config.MaxMessageBytes),
	)
	if len(header) > 0 {
		if emitErr := s.emit(Response{Type: "headers", ID: call.id, Metadata: metadataToJSON(header)}); emitErr != nil {
			return
		}
	}
	if err != nil {
		_ = s.emit(Response{
			Type:     "end",
			ID:       call.id,
			Status:   errorStatus(err, s.registry),
			Metadata: metadataToJSON(trailer),
		})
		return
	}

	encoded, err := s.marshalMessage(responseMessage)
	if err != nil {
		_ = s.emitError(call.id, "encode_response", err.Error())
		return
	}
	if emitErr := s.emit(Response{Type: "message", ID: call.id, Body: encoded}); emitErr != nil {
		return
	}
	_ = s.emit(Response{
		Type:     "end",
		ID:       call.id,
		Status:   errorStatus(nil, s.registry),
		Metadata: metadataToJSON(trailer),
	})
}

func (s *Session) openStream(request Request) error {
	method, err := s.registry.Method(request.Method)
	if err != nil {
		return s.emitError(request.ID, "method_not_found", err.Error())
	}
	md, err := metadataFromJSON(request.Metadata)
	if err != nil {
		return s.emitError(request.ID, "invalid_metadata", err.Error())
	}

	ctx, cancel := s.callContext(request.TimeoutMS)
	ctx = metadata.NewOutgoingContext(ctx, md)
	stream, err := s.conn.NewStream(ctx, &grpc.StreamDesc{
		StreamName:    string(method.Name()),
		ServerStreams: method.IsStreamingServer(),
		ClientStreams: method.IsStreamingClient(),
	}, "/"+string(method.Parent().FullName())+"/"+string(method.Name()),
		grpc.MaxCallRecvMsgSize(s.config.MaxMessageBytes),
		grpc.MaxCallSendMsgSize(s.config.MaxMessageBytes),
	)
	if err != nil {
		cancel()
		return s.emitError(request.ID, "open_failed", err.Error())
	}

	call := &callState{
		id:     request.ID,
		method: method,
		cancel: cancel,
		stream: stream,
	}
	if err := s.addCall(call); err != nil {
		cancel()
		return s.emitError(request.ID, "call_rejected", err.Error())
	}
	if err := s.emit(Response{Type: "opened", ID: request.ID}); err != nil {
		s.cancelCall(request.ID)
		return err
	}

	s.wg.Add(1)
	go s.receiveStream(call)
	return nil
}

func (s *Session) receiveStream(call *callState) {
	defer s.wg.Done()
	defer s.removeCall(call)

	header, err := call.stream.Header()
	if err == nil && len(header) > 0 {
		if emitErr := s.emit(Response{
			Type:     "headers",
			ID:       call.id,
			Metadata: metadataToJSON(header),
		}); emitErr != nil {
			return
		}
	}

	for {
		responseMessage := dynamicpb.NewMessage(call.method.Output())
		err := call.stream.RecvMsg(responseMessage)
		if errors.Is(err, io.EOF) {
			_ = s.emit(Response{
				Type:     "end",
				ID:       call.id,
				Status:   errorStatus(nil, s.registry),
				Metadata: metadataToJSON(call.stream.Trailer()),
			})
			return
		}
		if err != nil {
			_ = s.emit(Response{
				Type:     "end",
				ID:       call.id,
				Status:   errorStatus(err, s.registry),
				Metadata: metadataToJSON(call.stream.Trailer()),
			})
			return
		}

		encoded, err := s.marshalMessage(responseMessage)
		if err != nil {
			_ = s.emitError(call.id, "encode_response", err.Error())
			call.cancel()
			return
		}
		if emitErr := s.emit(Response{Type: "message", ID: call.id, Body: encoded}); emitErr != nil {
			return
		}
	}
}

func (s *Session) sendMessage(request Request) error {
	call := s.getCall(request.ID)
	if call == nil {
		return s.emitError(request.ID, "unknown_id", "no open call has this id")
	}
	if call.stream == nil {
		return s.emitError(request.ID, "not_streaming", "this call does not accept messages")
	}

	call.mu.Lock()
	defer call.mu.Unlock()
	if call.sendClosed {
		return s.emitError(request.ID, "send_closed", "the request side is already closed")
	}

	message := dynamicpb.NewMessage(call.method.Input())
	if err := s.unmarshalBody(request.Body, message); err != nil {
		return s.emitError(request.ID, "invalid_message", err.Error())
	}
	if err := call.stream.SendMsg(message); err != nil {
		_ = s.emitError(request.ID, "send_failed", err.Error())
		call.cancel()
	}
	return nil
}

func (s *Session) closeSend(request Request) error {
	call := s.getCall(request.ID)
	if call == nil {
		return s.emitError(request.ID, "unknown_id", "no open call has this id")
	}
	if call.stream == nil {
		return s.emitError(request.ID, "not_streaming", "this call does not have a request stream")
	}

	call.mu.Lock()
	defer call.mu.Unlock()
	if call.sendClosed {
		return s.emitError(request.ID, "send_closed", "the request side is already closed")
	}
	call.sendClosed = true
	if err := call.stream.CloseSend(); err != nil {
		return s.emitError(request.ID, "close_failed", err.Error())
	}
	return nil
}

func (s *Session) callContext(timeoutMS int64) (context.Context, context.CancelFunc) {
	if timeoutMS > 0 {
		return context.WithTimeout(s.ctx, time.Duration(timeoutMS)*time.Millisecond)
	}
	return context.WithCancel(s.ctx)
}

func (s *Session) addCall(call *callState) error {
	s.callsMu.Lock()
	defer s.callsMu.Unlock()
	if _, exists := s.calls[call.id]; exists {
		return fmt.Errorf("a call with id %q is already active", call.id)
	}
	if len(s.calls) >= s.config.MaxConcurrentCalls {
		return fmt.Errorf("maximum concurrent call limit %d reached", s.config.MaxConcurrentCalls)
	}
	s.calls[call.id] = call
	return nil
}

func (s *Session) getCall(id string) *callState {
	s.callsMu.Lock()
	defer s.callsMu.Unlock()
	return s.calls[id]
}

func (s *Session) removeCall(call *callState) {
	s.callsMu.Lock()
	if s.calls[call.id] == call {
		delete(s.calls, call.id)
	}
	s.callsMu.Unlock()
}

func (s *Session) cancelCall(id string) bool {
	s.callsMu.Lock()
	call := s.calls[id]
	s.callsMu.Unlock()
	if call == nil {
		return false
	}
	call.cancel()
	return true
}

func (s *Session) cancelAll() {
	s.callsMu.Lock()
	calls := make([]*callState, 0, len(s.calls))
	for id, call := range s.calls {
		calls = append(calls, call)
		delete(s.calls, id)
	}
	s.callsMu.Unlock()
	for _, call := range calls {
		call.cancel()
	}
}

func (s *Session) unmarshalBody(body json.RawMessage, message proto.Message) error {
	if len(body) == 0 {
		body = json.RawMessage(`{}`)
	}
	return protojson.UnmarshalOptions{Resolver: s.registry}.Unmarshal(body, message)
}

func (s *Session) marshalMessage(message proto.Message) (json.RawMessage, error) {
	encoded, err := protojson.MarshalOptions{
		Resolver:        s.registry,
		EmitUnpopulated: s.config.EmitUnpopulated,
		UseProtoNames:   s.config.UseProtoNames,
	}.Marshal(message)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(encoded), nil
}

func (s *Session) emitError(id, code, message string) error {
	return s.emit(Response{
		ID:    id,
		Type:  "error",
		Error: &ErrorInfo{Code: code, Message: message},
	})
}

func (s *Session) emit(response Response) error {
	response.Version = ProtocolVersion
	s.outputMu.Lock()
	defer s.outputMu.Unlock()
	if err := s.encoder.Encode(response); err != nil {
		s.cancelAll()
		return err
	}
	return nil
}
