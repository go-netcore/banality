// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

var nt = time.Unix(1, 0)

var (
	tooLargeErr       = errors.New("http request too large")
	errConcurrentRead = errors.New("http: concurrent read")
	errStreamDetached = errors.New("http stream is detached")
)

type HttpStreamReader struct {
	IO.StreamBase
	C             *HttpConnectionStream
	_notify       threading.EventWaitHandle
	_remain       int64
	_mu           sync.Mutex
	_byteBuf      [1]byte
	_hasByte      bool
	_reading      bool
	_readSchedule bool
	_aborted      bool
	_detaching    bool
	_detached     bool
	_headerBudget bool
	_finish       atomic.Bool
	_lifetimeMu   sync.Mutex
	_lifetime     *threading.CancellationTokenSource
	_lifetimeGen  uint64
	_lifetimeDone bool
}

func (t *HttpStreamReader) Ctor() {
	t._remain = 0
	t._hasByte = false
	t._reading = false
	t._readSchedule = false
	t._aborted = false
	t._detaching = false
	t._detached = false
	t._headerBudget = false
	t._finish.Store(false)
	t._notify = threading.CreateEventWaitHandle(threading.Auto)
	t._lifetimeMu.Lock()
	t._lifetime = nil
	t._lifetimeGen = 0
	t._lifetimeDone = false
	t._lifetimeMu.Unlock()
}

func (t *HttpStreamReader) Ctor_(c *HttpConnectionStream, remain int64) {
	t.Ctor()
	t.C = c
	t._remain = remain
	t._headerBudget = true
}

// BeginRequest 为一条新请求重置请求头读取预算。请求体和 keep-alive 后续请求
// 不共享该预算；解析请求头完成后由 EndRequestHeaders 关闭计数。
func (t *HttpStreamReader) BeginRequest(limit int64) {
	if t == nil {
		return
	}
	t._mu.Lock()
	t._remain = limit
	t._headerBudget = limit > 0
	t._mu.Unlock()
}

// EndRequestHeaders 结束当前请求的请求头预算，之后的请求体读取不再受
// MaxRequestBufferSize 限制。
func (t *HttpStreamReader) EndRequestHeaders() {
	if t == nil {
		return
	}
	t._mu.Lock()
	t._headerBudget = false
	t._mu.Unlock()
}

// SetLifetime 为连接安装新的请求生命周期源。旧的生命周期源会在完成切换后
// 取消并释放，避免调用方持有已过期的源。
func (t *HttpStreamReader) SetLifetime(source *threading.CancellationTokenSource) {
	if t == nil {
		return
	}
	t._lifetimeMu.Lock()
	if t._lifetimeDone {
		t._lifetimeMu.Unlock()
		cancelAndDisposeLifetime(source)
		return
	}
	old := t._lifetime
	t._lifetime = source
	t._lifetimeGen++
	t._lifetimeMu.Unlock()
	cancelAndDisposeLifetime(old)
}

// ResetLifetime 为 keep-alive 的下一条请求创建新的生命周期源。连接已进入
// 关闭阶段时不再创建新源，防止停机取消后又被请求收尾重新激活。
func (t *HttpStreamReader) ResetLifetime() bool {
	if t == nil {
		return false
	}
	t._lifetimeMu.Lock()
	if t._lifetimeDone {
		t._lifetimeMu.Unlock()
		return false
	}
	old := t._lifetime
	t._lifetime = threading.NewCancellationTokenSource()
	t._lifetimeGen++
	t._lifetimeMu.Unlock()
	cancelAndDisposeLifetime(old)
	return true
}

// CloseLifetime 永久停止该连接的生命周期源创建，并取消当前请求。
func (t *HttpStreamReader) CloseLifetime() {
	if t == nil {
		return
	}
	t._lifetimeMu.Lock()
	old := t._lifetime
	t._lifetime = nil
	t._lifetimeGen++
	t._lifetimeDone = true
	t._lifetimeMu.Unlock()
	cancelAndDisposeLifetime(old)
}

// CancelLifetime 取消当前请求的生命周期令牌。
func (t *HttpStreamReader) CancelLifetime() {
	if t == nil {
		return
	}
	t._lifetimeMu.Lock()
	source := t._lifetime
	t._lifetimeMu.Unlock()
	if source != nil {
		source.Cancel()
	}
}

// CancelLifetimeAt 仅在 generation 仍是当前请求时取消生命周期，用于避免
// 上一条请求的迟到回调误取消 keep-alive 的下一条请求。
func (t *HttpStreamReader) CancelLifetimeAt(generation uint64) {
	if t == nil {
		return
	}
	t._lifetimeMu.Lock()
	var source *threading.CancellationTokenSource
	if t._lifetime != nil && t._lifetimeGen == generation {
		source = t._lifetime
	}
	t._lifetimeMu.Unlock()
	if source != nil {
		source.Cancel()
	}
}

// LifetimeGeneration 返回当前请求生命周期源的代次。
func (t *HttpStreamReader) LifetimeGeneration() uint64 {
	if t == nil {
		return 0
	}
	t._lifetimeMu.Lock()
	defer t._lifetimeMu.Unlock()
	return t._lifetimeGen
}

// LifetimeActive 报告连接是否仍允许创建请求生命周期。
func (t *HttpStreamReader) LifetimeActive() bool {
	if t == nil {
		return false
	}
	t._lifetimeMu.Lock()
	defer t._lifetimeMu.Unlock()
	return !t._lifetimeDone && t._lifetime != nil
}

func cancelAndDisposeLifetime(source *threading.CancellationTokenSource) {
	if source == nil {
		return
	}
	source.Cancel()
	source.Dispose()
}

func (t *HttpStreamReader) ReadTimeout() core.Property[time.Duration] {
	if t.C == nil {
		return core.PropertyFactory(func() time.Duration { return 0 }, func(time.Duration) {})
	}
	return t.C.ReadTimeout()
}

func (t *HttpStreamReader) WriteTimeout() core.Property[time.Duration] {
	if t.C == nil {
		return core.PropertyFactory(func() time.Duration { return 0 }, func(time.Duration) {})
	}
	return t.C.WriteTimeout()
}

func (t *HttpStreamReader) Read(p []byte) (n int, err error) {
	t._mu.Lock()
	if t._detaching || t._detached {
		t._mu.Unlock()
		return 0, errStreamDetached
	}
	if t._reading || t._readSchedule {
		t._mu.Unlock()
		return 0, errConcurrentRead
	}
	if t._headerBudget && t._remain <= 0 {
		t._mu.Unlock()
		return 0, tooLargeErr
	}
	if len(p) == 0 {
		t._mu.Unlock()
		return 0, nil
	}
	if t._headerBudget && int64(len(p)) > t._remain {
		p = p[:t._remain]
	}
	if t._hasByte {
		p[0] = t._byteBuf[0]
		t._hasByte = false
		if t._headerBudget {
			t._remain--
		}
		t._mu.Unlock()
		return 1, nil
	}
	if t.C == nil {
		t._mu.Unlock()
		return 0, errClosedConnection
	}
	t._reading = true
	t._mu.Unlock()

	n, err = t.C.Read(p)

	t._mu.Lock()
	t._reading = false
	if err != nil {
		HandleError(t.C, err)
	}
	if t._headerBudget {
		t._remain -= int64(n)
	}
	t._mu.Unlock()
	return n, err
}

func (t *HttpStreamReader) ReadAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if len(p) == 0 {
		return threading.FromResult[error](nil)
	}
	t._mu.Lock()
	if t._detaching || t._detached {
		t._mu.Unlock()
		return threading.FromResult(errStreamDetached)
	}
	t._mu.Unlock()
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpStreamReader)
		buffer := states[1].([]byte)
		_, err := io.ReadFull(s, buffer)
		return err
	}, cancellationToken, t, p)
}

func (t *HttpStreamReader) ReadSectionAsync(_ []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if offset != 0 || count < 0 || count > int64(len(t._byteBuf)) {
		return threading.FromResult(errors.New("http invalid stream read section"))
	}
	if count == 0 {
		return threading.FromResult[error](nil)
	}
	if cancellationToken != nil && cancellationToken.IsCancel() {
		return threading.FromResult[error](nil)
	}

	t._mu.Lock()
	if t._detaching || t._detached {
		t._mu.Unlock()
		return threading.FromResult(errStreamDetached)
	}
	if t._reading || t._readSchedule {
		t._mu.Unlock()
		return threading.FromResult(errConcurrentRead)
	}
	if t._hasByte {
		t._mu.Unlock()
		return threading.FromResult[error](nil)
	}
	if t._headerBudget && t._remain <= 0 {
		t._mu.Unlock()
		return threading.FromResult(tooLargeErr)
	}
	if t.C == nil {
		t._mu.Unlock()
		return threading.FromResult(errClosedConnection)
	}
	t._readSchedule = true
	t.ReadTimeout().Set(0)
	t._mu.Unlock()

	task := threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpStreamReader)
		c := states[1].(int64)
		s._mu.Lock()
		s._readSchedule = false
		s._reading = true
		s._mu.Unlock()
		defer s.finishRead()

		n, err := s.C.Read(s._byteBuf[:c])
		s._mu.Lock()
		if n > 0 {
			s._hasByte = true
			if s._headerBudget {
				s._remain -= int64(n)
			}
		}
		if ne, ok := err.(net.Error); ok && s._aborted && ne.Timeout() {
			// The timeout is expected while closing an idle keep-alive reader.
		} else if err != nil {
			HandleError(s.C, err)
			// 无请求体时该预读同时承担客户端断线探测。EOF、连接重置等终止错误
			// 必须取消当前请求，而不是等到业务任务自己返回。正常关闭产生的
			// 超时会被上面的 _aborted 分支过滤。
			defer s.CancelLifetime()
		}
		s._mu.Unlock()
		return err
	}, cancellationToken, t, count)
	// 专用任务在启动前被取消时 action 不会执行，Finally 负责兜底清理读取状态。
	task.Finally(func(states ...any) {
		states[0].(*HttpStreamReader).finishRead()
	}, t)
	return task
}

func (t *HttpStreamReader) finishRead() {
	if t == nil {
		return
	}
	t._mu.Lock()
	t._reading = false
	t._readSchedule = false
	t._aborted = false
	t._finish.Store(true)
	t._mu.Unlock()
	t._notify.Set()
}

// Detach 把连接读取权从 HTTP/1 解析器转交给升级协议。调用成功后，本实例
// 不再允许任何读取；返回值包含已预取但尚未交付的字节和原始连接。
func (t *HttpStreamReader) Detach() ([]byte, *HttpConnectionStream, error) {
	if t == nil {
		return nil, nil, errClosedConnection
	}
	t._mu.Lock()
	if t._detached || t._detaching {
		t._mu.Unlock()
		return nil, nil, errStreamDetached
	}
	t._detaching = true
	t._mu.Unlock()

	_ = t.Close()

	t._mu.Lock()
	defer t._mu.Unlock()
	if t._reading || t._readSchedule {
		t._detaching = false
		return nil, nil, errConcurrentRead
	}
	if t.C == nil {
		t._detaching = false
		return nil, nil, errClosedConnection
	}
	var prefix []byte
	if t._hasByte {
		prefix = append(prefix, t._byteBuf[0])
		t._hasByte = false
	}
	t._detaching = false
	t._detached = true
	return prefix, t.C, nil
}

func (t *HttpStreamReader) Close() error {
	t._mu.Lock()
	if !t._reading && !t._readSchedule {
		t._mu.Unlock()
		return nil
	}
	t._aborted = true
	t.ReadTimeout().Set(-1)
	for t._reading || t._readSchedule {
		t._mu.Unlock()
		<-t._notify.WaitOne(-1)
		t._mu.Lock()
	}
	t.ReadTimeout().Set(0)
	t._mu.Unlock()
	return nil
}

var errClosedConnection = errors.New("http connection is closed")
