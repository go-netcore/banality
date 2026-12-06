// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
)

type HttpResponseFeature struct {
	_c    int
	_h    header.IHeader
	_req  features.IHttpRequestFeature
	_body IO.Stream
	_dis  bool
}

func (t *HttpResponseFeature) Ctor() {
	t._c = 200
	t._h = nil
	t._body = nil
	t._req = nil
	t._dis = false
}

func (t *HttpResponseFeature) Ctor_(req features.IHttpRequestFeature, stream IO.Stream) {
	t.Ctor()
	t._req = req
	t._body = stream
}

func (t *HttpResponseFeature) StatusCode() core.Property[int] {
	return core.PropertyFactory(func() int {
		return t._c
	}, func(i int) {
		t._c = i
	})
}
func (t *HttpResponseFeature) Headers() header.IHeader {
	if t._h == nil {
		t._h = header.NewDefaultHeader()
	}
	return t._h
}

func (t *HttpResponseFeature) Body() core.Property[IO.Stream] {
	return core.PropertyFactory(func() IO.Stream {
		return t._body
	}, func(b IO.Stream) {
		t._body = b
	})
}
func (t *HttpResponseFeature) RequestFeature() features.IHttpRequestFeature {
	return t._req
}
