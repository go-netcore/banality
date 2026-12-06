// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/guid"
	"strconv"
	"strings"
)

type HttpConnectionFeature struct {
	_cid		string
	_la 		string
	_lp      	int
	_ra			string
	_rp     	int
	_stream		IO.Stream
}

func (t *HttpConnectionFeature) Ctor() {
	t._cid = ""
	t._la = ""
	t._lp = -1
	t._ra = ""
	t._rp = -1
	t._cid = guid.NewGuid().ToMicrosoftString()
}
func (t *HttpConnectionFeature) Ctor_(s IO.Stream) {
	t._cid = ""
	t._la = ""
	t._lp = -1
	t._ra = ""
	t._rp = -1
	t._cid = guid.NewGuid().ToMicrosoftString()
	t._stream = s
}

func (t *HttpConnectionFeature) ConnectionId() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._cid
	}, func(s string) {
		t._cid = s
	})
}

func (t *HttpConnectionFeature) RemoteAddress() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._ra
	}, func(s string) {
		t._ra = s
	})
}
func (t *HttpConnectionFeature) RemotePort() core.Property[int] {
	return core.PropertyFactory(func() int {
		if t._rp < 0 {
			a, ok := t._ra, true
			for ok {
				_, a, ok = strings.Cut(a, ":")
				if i, err := strconv.Atoi(a); err == nil {
					t._rp = i
					break
				}
			}
		}
		return t._rp
	}, func(s int) {
		t._rp = s
	})
}
func (t *HttpConnectionFeature) LocalAddress() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._la
	}, func(s string) {
		t._la = s
	})
}
func (t *HttpConnectionFeature) LocalPort() core.Property[int] {
	return core.PropertyFactory(func() int {
		if t._lp < 0 {
			a, ok := t._la, true
			for ok {
				_, a, ok = strings.Cut(t._la, ":")
				if i, err := strconv.Atoi(a); err == nil {
					t._lp = i
					break
				}
			}
		}
		return t._lp
	}, func(s int) {
		t._lp = s
	})
}
func (t *HttpConnectionFeature) Stream() IO.Stream {
	return t._stream
}

