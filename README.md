# grpc-sidecar

`grpc-sidecar` is a generic gRPC client that speaks a JSON Lines protocol over stdin and stdout. It loads Protobuf descriptors at startup and builds requests dynamically. It does not need generated client stubs for each service.

```text
Application                 grpc-sidecar                    Server
┌──────────────┐  JSON     ┌──────────────────────┐  gRPC  ┌──────────────┐
│ any language │ ────────> │ descriptor registry  │ ─────> │ gRPC service │
│ with pipes   │ <──────── │ dynamic Protobuf     │ <───── │              │
└──────────────┘  stdin/   │ gRPC client          │        └──────────────┘
                  stdout   └──────────────────────┘
```

The application only needs to spawn a process, write JSON to stdin, and read JSON from stdout. Logs stay on stderr.

**New to grpc-sidecar?** Read the [user guide](USER_GUIDE.md) for an end-to-end workflow. It covers descriptor sets, third-party `.proto` files, TLS, ProtoJSON request bodies, unary and streaming calls, metadata, errors, and shutdown.

## Features

* Unary, client-streaming, server-streaming, and bidirectional RPCs.
* Runtime descriptors from `FileDescriptorSet` files or gRPC server reflection.
* ProtoJSON request and response bodies.
* Concurrent calls with caller-selected IDs.
* Header and trailer metadata, including binary metadata.
* Per-call deadlines, cancellation, and message size limits.
* TLS, mutual TLS, custom CA bundles, authority and server-name overrides.
* No per-service code generation.

## Build

```sh
cd ~/go-dev/grpc-sidecar
go build -o grpc-sidecar .
```

Run the tests:

```sh
cd ~/go-dev/grpc-sidecar
go test ./...
```

## C application demo

[demo/README.md](demo/README.md) contains a complete C application. It spawns the sidecar, communicates through stdin/stdout, and calls unary and server-streaming RPCs. The demo server enables reflection, so it needs no local `protoc` installation or generated stubs.

```sh
cd ~/go-dev/grpc-sidecar/demo
make
./greeter-server
```

In another terminal:

```sh
cd ~/go-dev/grpc-sidecar/demo
./c-demo Alice
```

## Provide descriptors

The sidecar needs descriptors so it can map ProtoJSON to Protobuf. Choose one of these methods.

### Descriptor set

Use `protoc --include_imports` so the set contains the service files and all dependencies:

```sh
protoc \
  -I proto \
  --include_imports \
  --descriptor_set_out=services.pb \
  proto/greeter.proto proto/chat.proto
```

Start the sidecar:

```sh
./grpc-sidecar \
  -target 127.0.0.1:50051 \
  -protoset services.pb \
  -insecure
```

Repeat `-protoset` to load multiple sets.

### Server reflection

The server must enable gRPC server reflection. The sidecar uses reflection protocol v1.

```sh
./grpc-sidecar \
  -target 127.0.0.1:50051 \
  -reflect \
  -insecure
```

You can combine `-protoset` and `-reflect`. The sidecar rejects conflicting definitions of the same file.

## Example session

The sidecar writes `ready` after it loads descriptors:

```json
{"v":1,"type":"ready","protocol":"grpc-sidecar/1","pid":1234,"services":[{"name":"demo.Greeter","methods":[{"name":"SayHello","full_method":"/demo.Greeter/SayHello","input":"demo.HelloRequest","output":"demo.HelloReply","client_streaming":false,"server_streaming":false}]}]}
```

Send a unary request on stdin:

```json
{"v":1,"id":"u1","type":"call","method":"/demo.Greeter/SayHello","body":{"name":"Ada"},"timeout_ms":5000}
```

Read the response events from stdout:

```json
{"v":1,"type":"headers","id":"u1","metadata":{"x-request-id":["abc"]}}
{"v":1,"type":"message","id":"u1","body":{"message":"Hello Ada"}}
{"v":1,"type":"end","id":"u1","status":{"code":"OK"}}
```

Keep stdin open until the call finishes. Closing stdin cancels active calls and exits.

For a streaming call, send `open`, then `send`, then `close`:

```json
{"v":1,"id":"s1","type":"open","method":"/demo.Chat/Connect"}
{"v":1,"id":"s1","type":"send","body":{"text":"hello"}}
{"v":1,"id":"s1","type":"close"}
```

The sidecar emits `opened`, optional `headers`, zero or more `message` events, and one final `end` event.

See [PROTOCOL.md](PROTOCOL.md) for the complete protocol specification.

## Transport security

TLS is the default. Use system roots, or provide a private CA:

```sh
./grpc-sidecar \
  -target greeter.example.com:443 \
  -protoset services.pb \
  -cacert ca.pem
```

For mutual TLS:

```sh
./grpc-sidecar \
  -target greeter.example.com:443 \
  -protoset services.pb \
  -cacert ca.pem \
  -cert client.pem \
  -key client-key.pem
```

Use `-servername` or `-authority` when the endpoint name differs from the certificate or HTTP/2 authority. Use `-insecure` only for plaintext development endpoints.

## Main options

| Option | Default | Purpose |
|---|---|---|
| `-target` | `127.0.0.1:50051` | gRPC target. gRPC name syntax such as `dns:///host:port` works. |
| `-protoset` | none | Descriptor set file. Repeatable. |
| `-reflect` | `false` | Load descriptors through server reflection v1. |
| `-reflect-timeout` | `15s` | Reflection discovery deadline. |
| `-insecure` | `false` | Use plaintext HTTP/2 instead of TLS. |
| `-cacert` | none | PEM CA bundle. |
| `-cert`, `-key` | none | Mutual TLS client certificate and key. |
| `-servername` | none | TLS server-name override. |
| `-authority` | none | gRPC `:authority` override. |
| `-max-frame-bytes` | `16777216` | Maximum stdin frame size. |
| `-max-message-bytes` | `16777216` | Maximum gRPC send and receive message size. |
| `-max-concurrent-calls` | `256` | Maximum active calls. |
| `-emit-unpopulated` | `false` | Emit unpopulated ProtoJSON fields. |
| `-use-proto-names` | `false` | Use proto field names in output. |

Run `./grpc-sidecar -h` for the complete list.

## Design notes

The sidecar uses `protodesc` and `dynamicpb` to construct messages at runtime. `protojson` converts between JSON and dynamic messages. A standard gRPC client handles HTTP/2, TLS, flow control, metadata, and status handling.

The sidecar does not need a schema-free wire encoder. It needs descriptors for JSON mapping. Without descriptors, it could forward opaque Protobuf bytes, but it could not reliably map JSON field names and types to the binary wire format.

Treat descriptor files and reflection endpoints as trusted inputs. Metadata can contain credentials. The sidecar does not log message bodies or metadata by default.

## License

MIT. See [LICENSE](LICENSE).