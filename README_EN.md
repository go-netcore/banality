# GO-NETCORE Default HTTP Server

[![Go Reference](https://pkg.go.dev/badge/github.com/go-netcore/banality.svg)](https://pkg.go.dev/github.com/go-netcore/banality)
[![Go 1.21+](https://img.shields.io/badge/Go-1.21%2B-00ADD8?logo=go&style=flat-square)](https://go.dev/dl/)
[![Apache-2.0 License](https://img.shields.io/badge/license-Apache--2.0-blue.svg?style=flat-square)](LICENSE)
[![Latest Tag](https://img.shields.io/github/v/tag/go-netcore/banality.svg?style=flat-square)](https://github.com/go-netcore/banality/tags)

<div align="left">

[中文](README.md) | English

</div>

`banality` is the default HTTP server for GO-NETCORE and implements
`github.com/go-netcore/abs/server.IServer`. Built directly on the standard `net`
package, it owns listeners, TLS connections, HTTP/1.0 and HTTP/1.1 messages,
keep-alive, request bodies, and response writes. It exposes request, response,
connection, lifetime, and protocol-upgrade capabilities through the Feature
collection used by the HTTP pipeline.

This module provides the network host and HTTP/1.x protocol boundary. It does
not implement routing, sessions, authentication, static files, WebSocket
business logic, or an HTTP/2 frame runtime. HTTP/2 ALPN and h2c connections are
detected here and handed to the protocol module above it.

## Requirements

- Go 1.21 or later.
- `github.com/go-netcore/abs v1.0.2` or a compatible version.
- `github.com/go-netcore/core v1.0.2` or a compatible version.
- `github.com/go-netcore/ginject v1.0.1` or a compatible version.

## Installation

```bash
go get github.com/go-netcore/banality@latest
```

## Quick Start

`AddDefaultServer` registers the default server and its Feature builder with the
dependency-injection container. The program below registers the server, builds
the container, and resolves `server.IServer`; `ghost` or a custom host provides
the request pipeline:

```go
package main

import (
	"fmt"

	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/banality"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/ginject"
)

func main() {
	services := core.New[*ginject.ServiceCollection]()
	services.AddTransient(core.TypeOf[logging.ILogger](), core.TypeOf[*logging.Logger]())
	banality.AddDefaultServer(services)

	provider := services.BuildServiceProvider(nil)
	instance := ginject.GetRequiredService[server.IServer](provider)
	fmt.Printf("server ready: %T\n", instance)
}
```

Output:

```text
server ready: *banality.Server
```

`AddDefaultServer` only registers components; it does not open a listener. The
host supplies an `IHttpApplication`, calls `StartAsync`, and waits for both the
start task and `StopAsync` before exiting. When using `ghost`, the Web host
builder performs these steps automatically and exposes server options through
`ConfigureBanality`:

```go
builder.ConfigureBanality(func(_ ghost.IWebHostBuilderContext, options *server.Options) {
	options.MaxRequestBodySize().Set(64 << 20)
	options.KeepAliveTimeout().Set(90 * time.Second)
})
```

## Server Options

Options are properties on `*server.Options`. Their defaults are:

| Option | Default | Description |
| --- | --- | --- |
| `MaxRequestBufferSize` | 1 MiB | Maximum request-header buffer |
| `MaxResponseBufferSize` | 1 MiB | In-memory buffer before a response starts |
| `MaxRequestBodySize` | 28 MiB | Maximum request body; larger requests receive 413 |
| `MaxRequestHeaderCount` | 100 | Maximum number of request-header entries |
| `RequestHeadersTimeout` | 30 seconds | Deadline for reading complete request headers |
| `KeepAliveTimeout` | 120 seconds | Idle keep-alive connection lifetime |
| `RequestBodyTimeout` | 30 seconds | Body-read deadline measured from header completion |
| `ResponseWriteTimeout` | 30 seconds | Deadline for one response write, refreshed on each write |
| `MaxConcurrentConnection` | `1 << 32` | Connection-processing limit; positive minimum is 8 |
| `EnableLog` | `true` | Whether server lifecycle logs are emitted |
| `AutoChunk` | `false` | Whether responses beyond the buffer switch to chunked encoding |

Invalid option values panic immediately instead of failing only after a request
arrives. The server reads options in `StartAsync`; changing them while running
does not reload listeners.

## Protocols and TLS

- Listener addresses begin with `http://` or `https://`; other prefixes are startup errors.
- `https://` requires `server.IServerCertificateFeature` in the Feature collection to provide TLS certificates.
- When TLS negotiates `h2`, or a plaintext connection begins with the HTTP/2 client preface, the server creates `IHttp2ConnectionFeature`, detaches the raw connection, and hands it to the `http2` module.
- HTTP Upgrade is transferred through `IHttpUpgradeFeature.UpgradeAsync` as a bidirectional stream. WebSocket, h2c Upgrade, and other protocols are completed by their respective modules.
- HTTP/1.0 and HTTP/1.1 support keep-alive, `Content-Length`, chunked request bodies, trailers, `Expect: 100-continue`, HEAD, 204/304 framing, and connection reuse.

## Lifecycle and Concurrency

`StartAsync` is idempotent for one server instance and returns the listening
task. A missing application, absent address, or startup failure completes the
task promptly; listener failures are reported through the task error. `StopAsync`
may be called repeatedly and before startup. It cancels the server token, closes
listeners and active connections, cancels in-flight requests, and waits up to
three seconds for workers to finish.

A stopped server cannot be restarted. Callers must wait for both `StartAsync`
and `StopAsync`; otherwise listener failures, TLS configuration errors, and
shutdown timeouts can be lost. Each HTTP/1.x connection processes requests in
order, and `MaxConcurrentConnection` limits concurrent connections. Request
objects are pooled and must not be retained after a request completes.

## Current Limitations

- No HTTP/2 frame parser, routing, session, authentication, WebSocket business logic, or static-file service.
- No reverse proxy, HTTP/3, automatic certificate rotation, or structured metrics export.
- `StopAsync` uses a fixed three-second worker barrier; outstanding business tasks cannot block process shutdown indefinitely.
- After a protocol upgrade, connection ownership moves to the upper module and HTTP/1.x parsing stops.

## Documentation

- [API Reference](https://pkg.go.dev/github.com/go-netcore/banality)
- [Guides](https://doc.go-netcore.net/en/banality)
- [Source Repository](https://github.com/go-netcore/banality)

## License

This project is licensed under the [Apache License 2.0](LICENSE).
