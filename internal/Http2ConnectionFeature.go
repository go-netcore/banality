// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"strings"
)
import "github.com/go-netcore/core/IO"

// Http2ConnectionFeature holds the per-connection HTTP/2 negotiation state.
type Http2ConnectionFeature struct {
	_stream   IO.Stream
	_protocol string
}

// Ctor resets all connection-scoped state.
func (t *Http2ConnectionFeature) Ctor() {
	t._stream = nil
	t._protocol = ""
}

// Ctor_ initializes the feature for one accepted connection.
func (t *Http2ConnectionFeature) Ctor_(stream IO.Stream, protocol string) {
	t.Ctor()
	t._stream = stream
	t._protocol = strings.TrimSpace(protocol)
}

func (t *Http2ConnectionFeature) NegotiatedProtocol() string {
	return t._protocol
}

func (t *Http2ConnectionFeature) Stream() IO.Stream {
	if t == nil {
		return nil
	}
	return t._stream
}
