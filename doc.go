// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

// Package banality implements the GO-NETCORE style HTTP server.
//
// Version: 0.1.0
//
// A simple HTTP server implemented of server.IServer, adapted to
// the asynchronous mechanism of framework, supporting HTTP1.0,
// HTTP1.1,and corresponding TLS security policies.
//
// The extending method AddDefaultServer register Http server
// components to DI container. It is automatically called by
// the framework.
//
// # Off topic
//
// The server based on 'net' package of standards library but
// completely abandoned http.Server, I don't want to do this
// either, it's troublesome, but the goroutine in line 3089
// of go1.20/src/net/http/server.go cannot be managed. So I
// reluctantly implemented it, that was so disgusting...
//
// ԅ(¯﹃¯ԅ)
//
// # Core Object
//
// Server
package banality
// @ Create by 18lii 2025-3-19

import _ "unsafe"

//go:nosplit
//go:linkname __logf github.com/go-netcore/core/logging.__log_framework
func __logf(format string, args ...any)