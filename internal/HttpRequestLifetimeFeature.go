// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

type HttpRequestLifetimeFeature struct {
	_cancellationToken *threading.CancellationTokenSource
}

func (t *HttpRequestLifetimeFeature) Ctor() {
	t._cancellationToken = nil
}

func (t *HttpRequestLifetimeFeature) Ctor_(source *threading.CancellationTokenSource) {
	t.Ctor()
	t._cancellationToken = source
}

func (t *HttpRequestLifetimeFeature) RequestAborted() core.Property[*threading.CancellationToken] {
	return core.PropertyFactory(func() *threading.CancellationToken {
		if t == nil || t._cancellationToken == nil {
			return nil
		}
		return t._cancellationToken.Token()
	}, func(s *threading.CancellationToken) {
		if t == nil {
			return
		}
		if t._cancellationToken != nil && t._cancellationToken.Token() != s {
			t._cancellationToken.Dispose()
		}
		t._cancellationToken = threading.CreateLinkedTokenSource(s)
	})
}

func (t *HttpRequestLifetimeFeature) Abort() {
	if t == nil || t._cancellationToken == nil {
		return
	}
	t._cancellationToken.Cancel()
}
