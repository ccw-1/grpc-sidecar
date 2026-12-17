# grpc-sidecar stdio protocol

Version 1 uses JSON Lines over stdin and stdout. The protocol supports unary and streaming RPCs, concurrent calls, metadata, timeouts, cancellation, and ProtoJSON message bodies. It does not require generated client stubs.

## 1. Transport and framing

* Write one UTF-8 JSON object per line to the sidecar's stdin.
* Read one JSON object per line from stdout.
* Keep diagnostics on stderr. The sidecar never writes logs to stdout.
* Separate frames with `\n`. The sidecar accepts `\r\n`.
* Empty lines are ignored.
* Do not pretty-print a frame across multiple lines.
* The default maximum frame size is 16 MiB. `-max-frame-bytes` changes it.

Every request and response has these common fields:

| Field | Type | Meaning |
|---|---|---|
| `v` | integer | Protocol version. It must be `1`. |
| `type` | string | Frame type. |
| `id` | string | Caller-chosen correlation ID. Required on requests. |

IDs must be non-empty and unique among active calls. Events from concurrent calls can interleave, so use `id` to correlate them. An ID can be reused after its `end` or terminal `error` event.

The `ready` frame has no `id`. A malformed frame can produce an `error` with no `id`.

## 2. Startup

The sidecar loads descriptors before it starts the protocol. It then writes `ready`:

```json
{"v":1,"type":"ready","protocol":"grpc-sidecar/1","pid":1234,"services":[{"name":"demo.Greeter","methods":[{"name":"SayHello","full_method":"/demo.Greeter/SayHello","input":"demo.HelloRequest","output":"demo.HelloReply","client_streaming":false,"server_streaming":false}]}]}
```

`services` describes the loaded descriptors. It includes method paths and streaming modes. Wait for `ready` before sending requests when the application needs to discover methods.

Startup failures, such as an unreadable descriptor set or unavailable reflection service, go to stderr and terminate the process. They do not produce a `ready` frame.

## 3. Requests

### `ping`

Checks that the protocol loop responds.

```json
{"v":1,"id":"p1","type":"ping"}
```

Response:

```json
{"v":1,"type":"pong","id":"p1"}
```

### `call`

Invokes a unary method. `call` rejects client-streaming or server-streaming methods.

```json
{"v":1,"id":"u1","type":"call","method":"/demo.Greeter/SayHello","body":{"name":"Ada"},"metadata":{"authorization":"Bearer token"},"timeout_ms":5000}
```

Fields:

| Field | Required | Meaning |
|---|---|---|
| `method` | yes | Full gRPC path: `/package.Service/Method`. |
| `body` | no | ProtoJSON request message. Omitted means `{}`. |
| `metadata` | no | Outgoing gRPC metadata. |
| `timeout_ms` | no | Deadline for the whole call. Omitted or `0` means no sidecar deadline. |

A successful call emits `message`, then `end`. A gRPC failure emits `end` with a non-`OK` status. A local encoding or setup failure emits `error` and no `end`.

### `open`

Starts a streaming call. It also accepts unary methods, although `call` is simpler for unary RPCs.

```json
{"v":1,"id":"s1","type":"open","method":"/demo.Chat/Connect","metadata":{"tenant":"example"},"timeout_ms":30000}
```

The sidecar responds with `opened` or `error`:

```json
{"v":1,"type":"opened","id":"s1"}
```

After `opened`, use `send`, `close`, and `cancel` with the same ID. The sidecar can emit `headers`, `message`, and `end` events while the request side remains open.

### `send`

Sends one request message on an open stream.

```json
{"v":1,"id":"s1","type":"send","body":{"text":"hello"}}
```

An invalid ProtoJSON body produces `error` with code `invalid_message`. The stream remains open, so the caller can send a corrected message. A transport send failure produces `send_failed`, cancels the stream, and can be followed by `end`.

### `close`

Half-closes the request side. It takes no `body`.

```json
{"v":1,"id":"s1","type":"close"}
```

There is no direct acknowledgement. The server can still send messages. The call finishes with `end`.

For client-streaming and bidirectional methods, send all request messages before `close`. Server-streaming methods normally need one `send`, then `close`.

### `cancel`

Cancels an active call.

```json
{"v":1,"id":"s1","type":"cancel"}
```

A known ID gets no acknowledgement. The receive side finishes with `end`, normally with status `CANCELLED`. An unknown ID produces `error` with code `unknown_id`.

## 4. Responses and events

### `headers`

Carries response header metadata. The sidecar omits this event when the server sends no headers.

```json
{"v":1,"type":"headers","id":"u1","metadata":{"x-request-id":["abc"]}}
```

### `message`

Carries one ProtoJSON response message.

```json
{"v":1,"type":"message","id":"u1","body":{"message":"Hello Ada"}}
```

Unary calls produce at most one `message`. Streaming calls can produce any number.

### `end`

Marks the end of an RPC. No events for that ID follow `end`.

```json
{"v":1,"type":"end","id":"u1","status":{"code":"OK"},"metadata":{"x-trailer":["done"]}}
```

`status.code` uses the canonical `google.rpc.Code` name, such as `OK`, `INVALID_ARGUMENT`, `NOT_FOUND`, `UNAVAILABLE`, or `DEADLINE_EXCEEDED`. `status.message` contains the server's message. `status.details` contains ProtoJSON representations of `google.rpc.Status` details when they can be resolved.

`metadata` on `end` contains trailer metadata. A non-`OK` status is a normal RPC result, not a protocol `error`.

### `error`

Reports a protocol or local processing failure.

```json
{"v":1,"type":"error","id":"u1","error":{"code":"invalid_message","message":"proto: ..."}}
```

Common error codes:

| Code | Meaning |
|---|---|
| `invalid_json` | The line is not valid JSON. |
| `invalid_version` | `v` is not `1`. |
| `invalid_request` | The request lacks a valid `id`. |
| `unknown_type` | The request type is unknown. |
| `method_not_found` | The service or method is absent from the descriptors. |
| `method_not_unary` | `call` targeted a streaming method. |
| `invalid_metadata` | Metadata has an invalid shape or base64 value. |
| `invalid_message` | ProtoJSON does not match the input message. |
| `call_rejected` | The ID is active or the concurrency limit was reached. |
| `unknown_id` | `send`, `close`, or `cancel` named an inactive ID. |
| `not_streaming` | `send` or `close` targeted a unary `call`. |
| `send_closed` | The request side already received `close`. |
| `open_failed` | gRPC could not create the stream. |
| `encode_response` | The sidecar could not encode a response message. |
| `frame_error` | The input framing failed, commonly because a frame exceeded the limit. |

An `error` for `call` or `open` terminates that request without `end`. Errors for an established stream do not necessarily terminate it, except for `send_failed` and fatal output or framing failures.

## 5. Metadata encoding

`metadata` is a JSON object. Each value can be a string or an array of strings:

```json
{"authorization":"Bearer token","x-tag":["a","b"]}
```

Responses always use arrays. Keys ending in `-bin` contain binary metadata. Their JSON values are base64 strings. The sidecar decodes outgoing values and encodes incoming values.

## 6. Message encoding

Bodies use ProtoJSON with the loaded descriptors:

* Input accepts proto field names and JSON field names.
* Output uses lowerCamelCase unless `-use-proto-names` is set.
* Output omits unpopulated fields unless `-emit-unpopulated` is set.
* Unknown fields and type mismatches are rejected.
* 64-bit integers use JSON strings.
* `bytes` values use base64.
* Enums use symbolic names when defined.

The sidecar resolves `google.protobuf.Any` and extension types through the loaded descriptors.

## 7. Ordering and concurrency

The sidecar processes input frames sequentially, but RPCs run concurrently. Calls with different IDs can interleave. For one ID:

* `headers` precedes all `message` events when present.
* `end` is the final event.
* A unary `call` produces `message` only when the RPC succeeds.
* A stream can produce messages in both directions until either side closes or fails.

The default limit is 256 active calls. `-max-concurrent-calls` changes it.

## 8. Shutdown

Closing stdin cancels active calls and shuts down the sidecar. SIGINT and SIGTERM do the same. The sidecar exits with status 0 after a clean protocol session. Fatal startup, framing, or output errors exit with status 1 and write a diagnostic to stderr.