// Copyright (c) 2025 18lii. All rights reserved.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the LICENSE file.

// Package banality implements the default HTTP/1.x server for GO-NETCORE.
//
// Server implements github.com/go-netcore/abs/server.IServer. It owns TCP
// listeners, TLS wrapping, HTTP/1.0 and HTTP/1.1 request parsing, keep-alive,
// request and response streams, connection lifetime, and protocol upgrades. A
// per-request Feature collection exposes the objects consumed by the HTTP
// pipeline. Request, response, and connection objects are pooled to reduce
// allocation pressure.
//
// # Requirements
//
// Go 1.21 or later, github.com/go-netcore/abs v1.0.2 or a compatible version,
// github.com/go-netcore/core v1.0.2 or a compatible version, and
// github.com/go-netcore/ginject v1.0.1 or a compatible version are required.
//
// # Registration
//
// AddDefaultServer registers the server, its Feature builder, and server
// options with a dependency-injection service collection:
//
//	services := core.New[*ginject.ServiceCollection]()
//	services.AddTransient(core.TypeOf[logging.ILogger](), core.TypeOf[*logging.Logger]())
//	banality.AddDefaultServer(services)
//
//	provider := services.BuildServiceProvider(nil)
//	instance := ginject.GetRequiredService[server.IServer](provider)
//
// Registration does not start a listener. The host must supply an
// http.IHttpApplication, call StartAsync, and wait for both the start task and
// StopAsync before exiting. The ghost Web host builder performs this wiring by
// default and exposes configuration through ConfigureBanality.
//
// # Configuration
//
// Server behavior is configured through server.Options. The options bound
// request-header and body sizes, header count, response buffering, keep-alive,
// read and write deadlines, concurrent connections, logging, and automatic
// chunked responses. Default limits are intentionally finite; oversized
// requests fail with the appropriate HTTP error instead of growing buffers
// without bound. Invalid option values panic during configuration, before a
// listener starts.
//
// Listener addresses must begin with http:// or https://. HTTPS requires an
// IServerCertificateFeature that supplies the TLS configuration. When TLS
// negotiates h2, or a plaintext connection starts with the HTTP/2 client
// preface, the server creates an IHttp2ConnectionFeature and detaches the raw
// connection for the http2 module. HTTP Upgrade is transferred through
// IHttpUpgradeFeature.UpgradeAsync so protocol modules can take ownership of
// the connection.
//
// # Lifecycle
//
// StartAsync is idempotent for one server instance and returns the task that
// represents the running listeners. Startup failures are reported through that
// task. StopAsync is idempotent, may be called before StartAsync, closes
// listeners and active connections, cancels in-flight requests, and waits for a
// bounded worker shutdown. A server cannot be restarted after shutdown.
//
// Callers should always wait for the start and stop tasks so that listener,
// TLS, request-processing, and shutdown errors are observable. HTTP/1.x requests
// on one connection are processed in order; concurrency is bounded by
// MaxConcurrentConnection. Objects supplied to an HTTP context are owned by that
// request and must not be retained after it completes.
//
// # Current limitations
//
// The package does not implement HTTP/2 frame processing, routing, sessions,
// authentication, static files, WebSocket business logic, reverse proxying,
// HTTP/3, automatic certificate rotation, or structured metrics. Those
// capabilities belong to other modules or custom hosts. After a protocol
// upgrade, the upper module owns the connection and this server stops HTTP/1.x
// parsing.
//
// # Core Objects
//
//	Server
//	AddDefaultServer
package banality
