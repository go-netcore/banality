// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"io"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)
import (
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
)

type HttpRequestFeature struct {
	_url         *url.URL
	_path        string
	_pathBase    string
	_method      methods.HttpMethod
	_scheme      string
	_host        string
	_query       map[string][]string
	_protocol    string
	_major       int
	_minor       int
	_headers     header.IHeader
	_stream      IO.Stream
	_body        IO.Stream
	_contentType []string
	_userAgent   []string
	_timestamp   time.Time
	_te          []string
	_bufferSize  int64
	_locker      sync.Mutex
	_reuse       atomic.Bool
	_chunked     bool
	_close       bool
	_beClose     bool
	_http2       bool
}

func (t *HttpRequestFeature) Ctor() {
	t._url = nil
	t._path = ""
	t._pathBase = ""
	t._method = ""
	t._scheme = ""
	t._host = ""
	t._query = nil
	t._protocol = ""
	t._major = -1
	t._minor = -1
	t._headers = nil
	t._stream = nil
	t._body = nil
	t._contentType = nil
	t._userAgent = nil
	t._timestamp = time.Now()
	t._chunked = false
	t._te = nil
	t._bufferSize = 0
	t._close = false
	t._beClose = false
	t._http2 = false
	t._reuse.Store(false)
}

func (t *HttpRequestFeature) Ctor_(stream IO.Stream, bs int64) {
	t.Ctor()
	t._stream = stream
	t._bufferSize = bs
}

func (t *HttpRequestFeature) Url() core.Property[*url.URL] {
	return core.PropertyFactory(func() *url.URL {
		return t._url
	}, func(s *url.URL) {
		t._url = s
	})
}

func (t *HttpRequestFeature) Method() core.Property[methods.HttpMethod] {
	return core.PropertyFactory(func() methods.HttpMethod {
		return t._method
	}, func(s methods.HttpMethod) {
		t._method = s
	})
}
func (t *HttpRequestFeature) Scheme() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._scheme
	}, func(s string) {
		t._scheme = s
	})
}

func (t *HttpRequestFeature) Host() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._host
	}, func(s string) {
		t._host = s
	})
}
func (t *HttpRequestFeature) PathBase() core.Property[string] {
	return core.PropertyFactory(func() string {
		if t._pathBase == "" {
			t._pathBase = t.Url().Get().RawPath
		}
		return t._pathBase
	}, func(s string) {
		t._pathBase = s
	})
}
func (t *HttpRequestFeature) Path() core.Property[string] {
	return core.PropertyFactory(func() string {
		if t._path == "" {
			t._path = t.Url().Get().Path
		}
		return t._path
	}, func(s string) {
		t._path = s
	})
}

func (t *HttpRequestFeature) Query() core.Property[map[string][]string] {
	return core.PropertyFactory(func() map[string][]string {
		if t._query == nil {
			t._query = t.Url().Get().Query()
		}
		return t._query
	}, func(s map[string][]string) {
		t._query = s
	})
}

func (t *HttpRequestFeature) QueryString() string {
	return t.Url().Get().RawQuery
}
func (t *HttpRequestFeature) Protocol() core.Property[string] {
	return core.PropertyFactory(func() string {

		return t._protocol
	}, func(s string) {
		t._protocol = s
	})
}
func (t *HttpRequestFeature) ProtoMajor() core.Property[int] {
	return core.PropertyFactory(func() int {
		if t._major < 0 {
			t.Protocol()
		}
		return t._major
	}, func(m int) {
		t._major = m
	})
}
func (t *HttpRequestFeature) ProtoMinor() core.Property[int] {
	return core.PropertyFactory(func() int {
		if t._minor < 0 {
			t.Protocol()
		}
		return t._minor
	}, func(m int) {
		t._minor = m
	})
}
func (t *HttpRequestFeature) Headers() core.Property[header.IHeader] {
	return core.PropertyFactory(func() header.IHeader {
		return t._headers
	}, func(h header.IHeader) {
		t._headers = h
	})
}

func (t *HttpRequestFeature) TransferEncoding() core.Property[[]string] {
	return core.PropertyFactory(func() []string {
		return t._te
	}, func(i []string) {
		t._te = i
	})
}

func (t *HttpRequestFeature) Stream() core.Property[IO.Stream] {
	return core.PropertyFactory(func() IO.Stream {
		return t._stream
	}, func(stream IO.Stream) {
		t._stream = stream
	})
}

var empty = &EmptyBody{}

func (t *HttpRequestFeature) Body() core.Property[IO.Stream] {
	return core.PropertyFactory(func() IO.Stream {
		if t._body == nil {
			cl := int64(0)
			if t._headers != nil {
				cl = t._headers.ContentLength()
			}
			switch {
			case t._chunked:
				var reader io.Reader
				if request, ok := t._stream.(*HttpRequestStream); ok && request.R != nil {
					reader = request.R
				} else {
					reader = bufio.NewReader(t._stream)
				}
				t._body = &HttpRequestBodyStream{S: t._stream, R: reader, C: true, F: t, MaxSize: t._bufferSize}
			case cl > 0:
				t._body = &HttpRequestBodyStream{S: t._stream, R: io.LimitReader(t._stream, cl), F: t, MaxSize: t._bufferSize}
			default:
				t._body = empty
			}
			//request读取阶段已验证Expect头的合法性，此处只需判断是否存在即可
			if t._headers.ContainsKey(header.Expect) {
				t._body = &Http100ContinueStream{Stream: t._body}
			}
		}
		return t._body
	}, func(body IO.Stream) {
		t._body = body
	})
}

func (t *HttpRequestFeature) Timestamp() core.Property[time.Time] {
	return core.PropertyFactory(func() time.Time {
		return t._timestamp
	}, func(i time.Time) {
		t._timestamp = i
	})
}

func (t *HttpRequestFeature) Chunked() core.Property[bool] {
	return core.PropertyFactory(func() bool {
		return t._chunked
	}, func(b bool) {
		t._chunked = b
	})
}
func (t *HttpRequestFeature) IsHttp2() core.Property[bool] {
	return core.PropertyFactory(func() bool {
		return t._http2
	}, func(b bool) {
		t._http2 = b
	})
}
