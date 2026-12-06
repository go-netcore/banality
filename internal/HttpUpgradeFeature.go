// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

type UpgradeValues string

type HttpUpgradeFeature struct {
	_connection []string
	_upgrade    string
	_proto      string
	_req        features.IHttpRequestFeature
	_reader     *HttpRequestStream
	_stream     IO.Stream
}

func (t *HttpUpgradeFeature) Ctor() {
	t._connection = nil
	t._upgrade = ""
	t._proto = ""
	t._req = nil
	t._reader = nil
	t._stream = nil
}

func (t *HttpUpgradeFeature) Ctor_(r features.IHttpRequestFeature, reader *HttpRequestStream) {
	t.Ctor()
	t._req = r
	t._reader = reader
	t._stream = reader.S.C
}

func (t *HttpUpgradeFeature) Connection() []string {
	if t == nil || t._req == nil {
		return nil
	}
	if t._connection == nil {
		t._connection = t._req.Headers().Get().Connection().Get()
	}
	return t._connection
}

func (t *HttpUpgradeFeature) UpgradeProtocol() string {
	if t == nil || t._req == nil {
		return ""
	}
	if t._upgrade == "" {
		t._upgrade = t._req.Headers().Get().Get(header.Upgrade)
	}
	return t._upgrade
}

func (t *HttpUpgradeFeature) IsUpgradableRequest() bool {
	if t == nil || t._req == nil || t._req.Headers().Get() == nil {
		return false
	}
	return containsToken(splitHeaderTokens(t._req.Headers().Get().Connection().Get()), "upgrade")
}

func (t *HttpUpgradeFeature) RequestedProtocols() string {
	if t == nil || t._req == nil {
		return ""
	}
	if t._proto == "" {
		t._proto = t._req.Protocol().Get()
	}
	return t._proto
}

func (t *HttpUpgradeFeature) UpgradeAsync() threading.TaskAny[IO.Stream] {
	return threading.RunTaskAny[IO.Stream](func(states ...any) IO.Stream {
		f := states[0].(*HttpUpgradeFeature)
		if f == nil || !f.IsUpgradableRequest() || f._reader == nil {
			return nil
		}
		prefix, connection, err := f._reader.DetachForUpgrade()
		if err != nil || connection == nil {
			return nil
		}
		r := &HttpUpgradeStream{}
		r.Ctor_(prefix, connection)
		return r
	}, nil, t)
}
