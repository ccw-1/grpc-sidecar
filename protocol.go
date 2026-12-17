package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	ProtocolVersion = 1
	ProtocolName    = "grpc-sidecar/1"
)

// Metadata accepts either a string or an array of strings for each key.
// Binary metadata keys ending in "-bin" use base64 values in JSON.
type Metadata map[string][]string

func (m *Metadata) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	decoded := make(Metadata, len(raw))
	for key, value := range raw {
		if string(value) == "null" {
			decoded[key] = nil
			continue
		}
		var single string
		if err := json.Unmarshal(value, &single); err == nil {
			decoded[key] = []string{single}
			continue
		}
		var multiple []string
		if err := json.Unmarshal(value, &multiple); err != nil {
			return fmt.Errorf("metadata %q must be a string or an array of strings", key)
		}
		decoded[key] = multiple
	}
	*m = decoded
	return nil
}

func (m Metadata) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string][]string(m))
}

type Request struct {
	Version   int             `json:"v"`
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	Method    string          `json:"method,omitempty"`
	Body      json.RawMessage `json:"body,omitempty"`
	Metadata  Metadata        `json:"metadata,omitempty"`
	TimeoutMS int64           `json:"timeout_ms,omitempty"`
}

type Response struct {
	Version  int             `json:"v"`
	Type     string          `json:"type"`
	ID       string          `json:"id,omitempty"`
	Protocol string          `json:"protocol,omitempty"`
	PID      int             `json:"pid,omitempty"`
	Services []ServiceInfo   `json:"services,omitempty"`
	Body     json.RawMessage `json:"body,omitempty"`
	Metadata Metadata        `json:"metadata,omitempty"`
	Status   *StatusInfo     `json:"status,omitempty"`
	Error    *ErrorInfo      `json:"error,omitempty"`
}

type StatusInfo struct {
	Code    string            `json:"code"`
	Message string            `json:"message,omitempty"`
	Details []json.RawMessage `json:"details,omitempty"`
}

type ErrorInfo struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func metadataFromJSON(input Metadata) (metadata.MD, error) {
	result := metadata.MD{}
	for key, values := range input {
		key = strings.ToLower(key)
		if strings.HasSuffix(key, "-bin") {
			for _, value := range values {
				decoded, err := base64.StdEncoding.DecodeString(value)
				if err != nil {
					return nil, fmt.Errorf("metadata %q: invalid base64 value: %w", key, err)
				}
				result[key] = append(result[key], string(decoded))
			}
			continue
		}
		result[key] = append(result[key], values...)
	}
	return result, nil
}

func metadataToJSON(input metadata.MD) Metadata {
	if len(input) == 0 {
		return nil
	}
	result := make(Metadata, len(input))
	for key, values := range input {
		if strings.HasSuffix(key, "-bin") {
			encoded := make([]string, 0, len(values))
			for _, value := range values {
				encoded = append(encoded, base64.StdEncoding.EncodeToString([]byte(value)))
			}
			result[key] = encoded
			continue
		}
		result[key] = append([]string(nil), values...)
	}
	return result
}

type protoJSONResolver interface {
	protoregistry.ExtensionTypeResolver
	protoregistry.MessageTypeResolver
}

func makeStatus(grpcStatus *status.Status, resolver protoJSONResolver) *StatusInfo {
	if grpcStatus == nil {
		grpcStatus = status.New(codes.OK, "")
	}
	result := &StatusInfo{
		Code:    code.Code(grpcStatus.Code()).String(),
		Message: grpcStatus.Message(),
	}
	for _, detail := range grpcStatus.Proto().GetDetails() {
		encoded, err := protojson.MarshalOptions{Resolver: resolver}.Marshal(detail)
		if err != nil {
			continue
		}
		result.Details = append(result.Details, json.RawMessage(encoded))
	}
	return result
}

func errorStatus(err error, resolver protoJSONResolver) *StatusInfo {
	if err == nil {
		return makeStatus(status.New(codes.OK, ""), resolver)
	}
	return makeStatus(status.Convert(err), resolver)
}
