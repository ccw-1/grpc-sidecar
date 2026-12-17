# C application demo

This demo uses C as the application language. The C program has no gRPC, Protobuf, HTTP/2, or JSON library dependency. It only needs POSIX process and pipe APIs.

The Go server is also self-contained. It builds its descriptors at runtime and enables gRPC reflection, so the demo does not need `protoc` or generated Go stubs.

## Build

Requirements:

* Go 1.27 or later.
* A C compiler with POSIX support.

From this directory:

```sh
make
```

This builds:

* `../grpc-sidecar`: the sidecar.
* `greeter-server`: the demo gRPC server.
* `c-demo`: the C application.

## Run

Start the server in one terminal:

```sh
cd ~/go-dev/grpc-sidecar/demo
./greeter-server
```

Run the C application in another terminal:

```sh
cd ~/go-dev/grpc-sidecar/demo
./c-demo Alice
```

Expected output:

```text
sidecar is ready
greeting: Hello, Alice!
watch: Hello, Alice! (1/3)
watch: Hello, Alice! (2/3)
watch: Hello, Alice! (3/3)
```

The server logs to stderr. Stop it with Ctrl-C.

## What the C application does

`c-demo` performs these steps:

1. Creates two pipes.
2. Forks and executes `grpc-sidecar` with `-target`, `-reflect`, and `-insecure`.
3. Connects the pipes to the sidecar's stdin and stdout.
4. Reads the `ready` frame.
5. Sends a unary `call` for `/demo.Greeter/SayHello`.
6. Sends `open`, `send`, and `close` for the server-streaming `/demo.Greeter/Watch` method.
7. Extracts the `message` strings from ProtoJSON responses and prints them.
8. Closes stdin, waits for the sidecar to exit, and reports the result.

The C code constructs JSON directly and extracts the demo's `message` field with a small helper. It is intentionally minimal and is not a general JSON parser.

## Custom arguments

```text
./c-demo [name] [sidecar-path] [target]
```

Defaults:

| Argument | Default |
|---|---|
| `name` | `world` |
| `sidecar-path` | `../grpc-sidecar` |
| `target` | `127.0.0.1:50051` |

For example:

```sh
./c-demo Bob /tmp/grpc-sidecar 127.0.0.1:50052
```

Start the server on a matching address:

```sh
./greeter-server -listen 127.0.0.1:50052
```

## Files

| File | Purpose |
|---|---|
| `greeter.proto` | Human-readable service definition used by the demo. |
| `server/main.go` | Reflection-enabled dynamic gRPC server. |
| `app.c` | C application and stdio protocol client. |
| `Makefile` | Builds the sidecar, server, and C application. |

The server constructs descriptors equivalent to `greeter.proto` at runtime. This keeps the demo independent of a local Protobuf compiler.