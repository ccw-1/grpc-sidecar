# grpc-sidecar user guide

## Overview

`grpc-sidecar` lets an application call gRPC services without generated client stubs. The application starts the sidecar, writes JSON requests to its stdin, and reads JSON events from its stdout. The sidecar converts JSON to Protobuf, performs the gRPC call, and converts the response back to JSON.

Two artifacts serve different purposes:

| Artifact | Purpose |
|---|---|
| Protobuf descriptor set | Describes services, methods, and message fields to the sidecar. |
| JSON Lines protocol | Carries requests and responses between the application and the sidecar at runtime. |

The sidecar does not consume a deployment JSON file. It does not generate request bodies from `.proto` files. The user or application derives each request body from the Protobuf message definition. The sidecar then uses the descriptors to encode that body as binary Protobuf.

## 1. Collect the required inputs

Before you start, obtain these items:

* The `grpc-sidecar` binary.
* The gRPC server address, such as `greeter.example.com:443`.
* The service `.proto` files and all their imports. Alternatively, obtain a compiled Protobuf `FileDescriptorSet`.
* The server's connection security requirements.
* Any authentication metadata, such as an authorization token.

A `.proto` file describes methods and messages. It does not normally specify the server address, credentials, or deployment-specific TLS settings.

## 2. Build the sidecar

Build the binary from this directory:

```sh
cd ~/go-dev/grpc-sidecar
go build -o grpc-sidecar .
```

The application does not need generated gRPC client stubs.

## 3. Provide service descriptors

The sidecar needs descriptors to map ProtoJSON field names and types to the Protobuf wire format. Choose a descriptor set, server reflection, or both.

### 3.1. Build a descriptor set from `.proto` files

Use `protoc` when the service provider supplies `.proto` source files:

```sh
protoc \
  -I proto \
  --include_imports \
  --descriptor_set_out=services.pb \
  proto/greeter.proto proto/chat.proto
```

This command has these requirements and effects:

* `-I proto` adds `proto` to the import search path.
* `--include_imports` includes imported files in the output. Imported files can define common messages, extensions, or well-known types.
* `--descriptor_set_out=services.pb` writes a binary `FileDescriptorSet`.
* The final arguments name each file that contains a service you want to call.
* `protoc` must resolve every import.

Pass `services.pb` to `-protoset`. Do not pass a `.proto` source file to `-protoset`.

If the provider already supplied a binary `FileDescriptorSet`, skip this step and pass that file directly.

Repeat `-protoset` to load multiple descriptor sets:

```sh
./grpc-sidecar \
  -target greeter.example.com:443 \
  -protoset common.pb \
  -protoset orders.pb
```

### 3.2. Use server reflection

Use `-reflect` when the server enables gRPC server reflection:

```sh
./grpc-sidecar \
  -target greeter.example.com:443 \
  -reflect
```

The sidecar uses reflection protocol v1. Reflection requires server support. A client cannot enable reflection on a third-party server.

You can combine `-reflect` and `-protoset`. The sidecar rejects conflicting definitions of the same file.

## 4. Configure transport security

TLS is the default.

Use a private CA when the server certificate chains to that CA:

```sh
./grpc-sidecar \
  -target greeter.example.com:443 \
  -protoset services.pb \
  -cacert ca.pem
```

Use mutual TLS when the server requires a client certificate:

```sh
./grpc-sidecar \
  -target greeter.example.com:443 \
  -protoset services.pb \
  -cacert ca.pem \
  -cert client.pem \
  -key client-key.pem
```

Supply `-cert` and `-key` together. Use these options when the endpoint requires them:

| Option | Purpose |
|---|---|
| `-servername` | Override the TLS server name checked against the certificate. |
| `-authority` | Override the gRPC `:authority` value. |
| `-insecure` | Use plaintext HTTP/2 instead of TLS. Use this only for development endpoints. |

A plaintext development invocation looks like this:

```sh
./grpc-sidecar \
  -target 127.0.0.1:50051 \
  -protoset services.pb \
  -insecure
```

## 5. Start the sidecar and wait for `ready`

The application normally starts the sidecar as a child process. It connects pipes to stdin and stdout, and captures stderr for diagnostics.

The three streams have distinct roles:

| Stream | Role |
|---|---|
| stdin | JSON requests from the application to the sidecar. |
| stdout | JSON events from the sidecar to the application. |
| stderr | Logs and startup diagnostics. |

Write one JSON object per line. Do not pretty-print a request across multiple lines. The sidecar accepts LF and CRLF line endings and ignores empty lines.

After the sidecar loads the descriptors, it writes a `ready` event:

```json
{"v":1,"type":"ready","protocol":"grpc-sidecar/1","pid":1234,"services":[{"name":"demo.Greeter","methods":[{"name":"SayHello","full_method":"/demo.Greeter/SayHello","input":"demo.HelloRequest","output":"demo.HelloReply","client_streaming":false,"server_streaming":false}]}]}
```

The `services` array reports:

* Service names.
* Method names.
* Full method paths.
* Input and output message type names.
* Client-streaming and server-streaming modes.

The `ready` event does not describe the fields inside each input message. Use the `.proto` definitions or descriptor contents to construct request bodies.

Startup failures, such as an unreadable descriptor set or an unavailable reflection service, go to stderr. The process terminates without a `ready` event.

Keep stdin open while calls are active. Closing stdin cancels active calls.

## 6. Derive the method path and request body

Consider this service definition:

```proto
syntax = "proto3";

package demo;

service Greeter {
  rpc SayHello(HelloRequest) returns (HelloReply);
  rpc Watch(WatchRequest) returns (stream HelloReply);
}

message HelloRequest {
  string name = 1;
}

message HelloReply {
  string message = 1;
}

message WatchRequest {
  string name = 1;
  int32 count = 2;
}
```

### 6.1. Construct the method path

A full gRPC method path has this form:

```text
/package.Service/Method
```

The example produces these paths:

| RPC | Full method path |
|---|---|
| `SayHello` | `/demo.Greeter/SayHello` |
| `Watch` | `/demo.Greeter/Watch` |

Use the `full_method` values from the `ready` event when the application discovers methods at runtime.

### 6.2. Construct the ProtoJSON body

The `body` member uses ProtoJSON for the RPC's input message.

For `HelloRequest`, this definition:

```proto
message HelloRequest {
  string name = 1;
}
```

produces this body:

```json
{"name":"Ada"}
```

Use these common mappings:

| Protobuf field | JSON representation |
|---|---|
| `string name = 1;` | `"name":"Ada"` |
| `int32 count = 2;` | `"count":3` |
| `int64 id = 3;` | `"id":"1234567890123"` |
| `bool active = 4;` | `"active":true` |
| `bytes data = 5;` | `"data":"AQID"` |
| `repeated string tags = 6;` | `"tags":["a","b"]` |
| Nested message | Nested JSON object |
| Enum | Symbolic name when defined, such as `"ACTIVE"` |

Follow these rules:

* Input accepts proto field names and JSON field names. A field declared as `page_size` normally accepts `page_size` or `pageSize`.
* Output uses lowerCamelCase unless the sidecar starts with `-use-proto-names`.
* Output omits unpopulated fields unless the sidecar starts with `-emit-unpopulated`.
* 64-bit integers use JSON strings.
* `bytes` values use base64.
* Repeated fields use JSON arrays.
* Unknown fields and type mismatches produce `invalid_message`.
* An omitted `body` means `{}`.

For example, this message:

```proto
message SearchRequest {
  string query = 1;
  int32 page_size = 2;
  int64 cursor = 3;
  repeated string tags = 4;
}
```

accepts this body:

```json
{"query":"Ada","pageSize":2,"cursor":"1234567890123","tags":["example","test"]}
```

The sidecar resolves `google.protobuf.Any` and extension types through the loaded descriptors.

## 7. Invoke a unary RPC

Use `call` when both streaming flags are false:

```json
{"v":1,"id":"u1","type":"call","method":"/demo.Greeter/SayHello","body":{"name":"Ada"},"timeout_ms":5000}
```

The request fields have these meanings:

| Field | Required | Meaning |
|---|---|---|
| `v` | Yes | Protocol version. It must be `1`. |
| `id` | Yes | Caller-chosen correlation ID. It must be unique among active calls. |
| `type` | Yes | `call` for a unary RPC. |
| `method` | Yes | Full gRPC method path. |
| `body` | No | ProtoJSON input message. Omitted means `{}`. |
| `metadata` | No | Outgoing gRPC metadata. |
| `timeout_ms` | No | Deadline for the whole call. Omitted or `0` means no sidecar deadline. |

A successful call emits a `message` event followed by an `end` event:

```json
{"v":1,"type":"message","id":"u1","body":{"message":"Hello Ada"}}
{"v":1,"type":"end","id":"u1","status":{"code":"OK"}}
```

The sidecar can emit a `headers` event before the `message` event.

## 8. Invoke a streaming RPC

Use `open`, `send`, and `close` for client-streaming, server-streaming, or bidirectional methods. `call` rejects streaming methods.

### 8.1. Open the stream

This example calls the server-streaming `Watch` method:

```json
{"v":1,"id":"s1","type":"open","method":"/demo.Greeter/Watch","timeout_ms":30000}
```

`open` also accepts `metadata` and `timeout_ms`. Wait for the `opened` event:

```json
{"v":1,"type":"opened","id":"s1"}
```

### 8.2. Send request messages

Send one message for this server-streaming example:

```json
{"v":1,"id":"s1","type":"send","body":{"name":"Ada","count":3}}
```

For a client-streaming or bidirectional method, send multiple `send` frames as needed.

### 8.3. Close the request side

```json
{"v":1,"id":"s1","type":"close"}
```

`close` half-closes the request side. It has no direct acknowledgement. The server can continue sending messages, and the call finishes with `end`.

The example can produce these events:

```json
{"v":1,"type":"message","id":"s1","body":{"message":"Hello Ada (1/3)"}}
{"v":1,"type":"message","id":"s1","body":{"message":"Hello Ada (2/3)"}}
{"v":1,"type":"message","id":"s1","body":{"message":"Hello Ada (3/3)"}}
{"v":1,"type":"end","id":"s1","status":{"code":"OK"}}
```

Use `cancel` with the same ID to cancel an active call:

```json
{"v":1,"id":"s1","type":"cancel"}
```

## 9. Send metadata

Place authentication and other gRPC metadata in the optional `metadata` member:

```json
{"v":1,"id":"u1","type":"call","method":"/demo.Greeter/SayHello","body":{"name":"Ada"},"metadata":{"authorization":"Bearer token","x-tenant":"example"},"timeout_ms":5000}
```

Metadata values can be strings or arrays of strings. Response metadata always uses arrays.

Keys ending in `-bin` contain binary metadata. Their JSON values use base64. Metadata can contain credentials, so avoid logging it unnecessarily.

## 10. Process responses and errors

Handle these event types:

| Event | Meaning |
|---|---|
| `headers` | Response header metadata. |
| `message` | One ProtoJSON response message. |
| `end` | Final RPC event. It contains the gRPC status and trailer metadata. |
| `error` | Protocol, local encoding, or request-processing failure. |
| `opened` | A streaming call opened successfully. |
| `pong` | Response to a `ping` request. |

`end` is the final event for its ID. A non-`OK` status in `end` is a normal gRPC result, not a protocol failure. Examples include `NOT_FOUND`, `UNAVAILABLE`, and `DEADLINE_EXCEEDED`.

Common `error` codes include:

| Error code | Common cause |
|---|---|
| `invalid_json` | The input line is not valid JSON. |
| `method_not_found` | The method path is wrong or its descriptors were not loaded. |
| `method_not_unary` | `call` targeted a streaming method. |
| `invalid_message` | ProtoJSON contains an unknown field or a value of the wrong type. |
| `invalid_metadata` | Metadata has an invalid shape or base64 value. |
| `call_rejected` | The ID is active or the concurrency limit was reached. |
| `unknown_id` | `send`, `close`, or `cancel` named an inactive ID. |

For `call` and `open`, a local encoding or setup failure emits `error` without `end`.

### Concurrent calls

The sidecar processes input frames sequentially, but RPCs run concurrently. Events from different calls can interleave.

Follow these rules:

* Choose a non-empty ID for each request.
* Keep IDs unique among active calls.
* Use the ID to correlate events.
* Reuse an ID only after its terminal `end` or `error` event.

## 11. Configure operational limits

These options control resource use and output format:

| Option | Default | Purpose |
|---|---|---|
| `-max-frame-bytes` | `16777216` | Maximum stdin JSON frame size. |
| `-max-message-bytes` | `16777216` | Maximum gRPC send and receive message size. |
| `-max-concurrent-calls` | `256` | Maximum active calls. |
| `-reflect-timeout` | `15s` | Reflection discovery deadline. |
| `-emit-unpopulated` | `false` | Emit unpopulated fields in ProtoJSON output. |
| `-use-proto-names` | `false` | Use proto field names instead of lowerCamelCase in output. |

Run `./grpc-sidecar -h` for the complete option list.

## 12. Shut down the sidecar

Close stdin after the calls finish. Closing stdin cancels active calls and shuts down the sidecar. SIGINT and SIGTERM perform the same operation.

The sidecar exits with status 0 after a clean protocol session. Fatal startup, framing, or output errors exit with status 1 and write a diagnostic to stderr.

## Deployment checklist

Before deploying the application, verify each item:

1. The application has the server address and required credentials.
2. All `.proto` imports are available, or the provider supplied a complete descriptor set.
3. The descriptor set includes imports through `protoc --include_imports`.
4. The deployment includes the descriptor sets, CA bundle, and client key pair when the configuration uses them.
5. The sidecar starts with the correct `-target`, `-protoset` or `-reflect`, and transport security options.
6. The application captures stderr and waits for `ready` before sending requests.
7. Each method path matches `/package.Service/Method`, or comes from the `ready` event.
8. Each body matches the RPC input message and uses valid ProtoJSON.
9. The application uses `call` for unary methods and `open`/`send`/`close` for streaming methods.
10. The application correlates concurrent events by ID.
11. The application handles both `error` events and non-`OK` statuses in `end` events.
12. The application keeps stdin open until active calls finish, then closes it and waits for the sidecar to exit.

## Troubleshooting

| Symptom | Checks |
|---|---|
| No `ready` event | Read stderr. Check descriptor paths, reflection availability, and TLS settings. |
| `method_not_found` | Check the package, service, and method path. Confirm that the descriptor set contains the service. |
| `invalid_message` | Compare the body with the input message. Check nested fields, enum names, integer types, base64 values, and unknown fields. |
| `method_not_unary` | Replace `call` with `open`, `send`, and `close`. |
| TLS certificate failure | Check `-cacert`, `-servername`, the certificate chain, and the endpoint name. |
| Mutual TLS failure | Supply both `-cert` and `-key`. Check that the server trusts the client certificate. |
| `UNAVAILABLE` in `end` | Treat this as a gRPC status. Check server availability, routing, credentials, and the deadline. |
| Frame or message size failure | Reduce the payload or increase `-max-frame-bytes` or `-max-message-bytes`. |

See [PROTOCOL.md](PROTOCOL.md) for the complete protocol specification. See [demo/README.md](demo/README.md) for a complete C application that starts the sidecar, sends unary and streaming requests, and shuts it down.
