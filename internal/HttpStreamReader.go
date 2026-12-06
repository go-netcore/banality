// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import "C"
import (
	"errors"
	"github.com/go-netcore/core"
	"net"
	"sync"
	"sync/atomic"
	"time"
)
import (
	"github.com/go-netcore/core/threading"
)

var nt = time.Unix(1, 0)
type HttpStreamReader struct {
	C       *HttpConnectionStream
	_notify threading.EventWaitHandle
	_remain int64
	_mu			sync.Mutex
	_byteBuf	[1]byte
	_hasByte	bool
	_reading	bool
	_aborted	bool
	_finish		atomic.Bool
	_lifetime	*threading.CancellationTokenSource
}

func (t *HttpStreamReader) Ctor() {
	t._remain = 0
	t._hasByte = false
	t._reading = false
	t._aborted = false
	t._finish.Store(false)
	t._notify = threading.CreateEventWaitHandle(threading.Auto)
	t._lifetime = nil
}
func (t *HttpStreamReader) Ctor_(c *HttpConnectionStream, remain int64) {
	t.Ctor()
	t.C = c
	t._remain = remain
}
func (t *HttpStreamReader) Lifetime() core.Property[*threading.CancellationTokenSource] {
	return core.PropertyFactory(func() *threading.CancellationTokenSource {
		return t._lifetime
	}, func(source *threading.CancellationTokenSource) {
		t._lifetime = source
	})
}
func (t *HttpStreamReader) ReadTimeout() core.Property[time.Duration] {
	return t.C.ReadTimeout()
}
func (t *HttpStreamReader) WriteTimeout() core.Property[time.Duration] {
	return t.C.WriteTimeout()
}
var tooLargeErr = errors.New("http request too large")
func (t *HttpStreamReader) Read(p []byte) (n int, err error) {
	t._mu.Lock()
	if t._reading {
		t._mu.Unlock()
		panic("http: concurrent error")
		//return -1, errors.New("http: concurrent error")
	}
	if t._remain <= 0 {
		t._mu.Unlock()
		return 0, tooLargeErr
	}
	if len(p) == 0 {
		t._mu.Unlock()
		return 0, nil
	}
	if int64(len(p)) > t._remain {
		p = p[:t._remain]
	}
	if t._hasByte {
		p[0] = t._byteBuf[0]
		t._hasByte = false
		t._mu.Unlock()
		return 1, nil
	}
	t._reading = true
	t._mu.Unlock()
	n, err = t.C.Read(p)

	t._mu.Lock()
	t._reading = false
	if err != nil {
		HandleError(t.C, err)
	}
	t._remain -= int64(n)
	t._mu.Unlock()
	return n, err
}

func (t *HttpStreamReader) ReadSectionAsync(_ []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._reading {
		panic("invalid concurrent ReadAsync call")
	}
	if t._hasByte {
		return threading.FromResult[error](nil)
	}
	t._reading = true
	t.ReadTimeout().Set(0)
	return threading.RunTaskF31(func(s *HttpStreamReader, o, c int64) error {
		n, err := s.C.Read(s._byteBuf[o:c])
		s._mu.Lock()
		if n == 1 {
			s._hasByte = true
		}
		if ne, ok := err.(net.Error); ok && s._aborted && ne.Timeout() {
			//与go1.20/src/net/http/server源码701~703行功能相同，忽略预期的错误
		} else if err != nil {
			HandleError(s.C, err)
		}
		s._aborted = false
		s._reading = false
		s._finish.Store(true)
		s._mu.Unlock()
		s._notify.Set()
		return err
	}, cancellationToken, t, offset, count)
}

func (t *HttpStreamReader) Close() error {
	t._mu.Lock()
	defer t._mu.Unlock()
	if !t._reading {
		return nil
	}
	t._aborted = true
	t.ReadTimeout().Set(-1)
	for t._reading {
		t._mu.Unlock()
		t._notify.WaitOne(-1)
		t._mu.Lock()
	}
	t.ReadTimeout().Set(0)
	return nil
}
