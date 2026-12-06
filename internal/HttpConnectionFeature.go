// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"net"
	"strconv"
	"strings"

	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/guid"
)

type HttpConnectionFeature struct {
	_cid    string
	_la     string
	_lp     int
	_ra     string
	_rp     int
	_stream IO.Stream
}

func (t *HttpConnectionFeature) Ctor() {
	t._cid = ""
	t._la = ""
	t._lp = -1
	t._ra = ""
	t._rp = -1
	t._stream = nil
	t._cid = guid.NewGuid().ToMicrosoftString()
}
func (t *HttpConnectionFeature) Ctor_(s IO.Stream) {
	t.Ctor()
	t._stream = s
}

func parsePort(address string) int {
	if _, port, err := net.SplitHostPort(address); err == nil {
		if value, err := strconv.Atoi(port); err == nil {
			return value
		}
		return -1
	}
	index := strings.LastIndexByte(address, ':')
	if index < 0 || index == len(address)-1 {
		return -1
	}
	value, err := strconv.Atoi(address[index+1:])
	if err != nil {
		return -1
	}
	return value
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
		t._rp = -1
	})
}
func (t *HttpConnectionFeature) RemotePort() core.Property[int] {
	return core.PropertyFactory(func() int {
		if t._rp < 0 {
			t._rp = parsePort(t._ra)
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
		t._lp = -1
	})
}
func (t *HttpConnectionFeature) LocalPort() core.Property[int] {
	return core.PropertyFactory(func() int {
		if t._lp < 0 {
			t._lp = parsePort(t._la)
		}
		return t._lp
	}, func(s int) {
		t._lp = s
	})
}
func (t *HttpConnectionFeature) Stream() IO.Stream {
	return t._stream
}
