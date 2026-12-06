// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)
import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

const (
	CloseAfterReply   byte = 0x1
	ExpectUnsupported byte = 0x2
	EarlyClose        byte = 0x3
	ReadCloseBody     byte = 0x4
	TooLarge          byte = 0x8
	MaxSizeAndClose   byte = 0x9
	CloseAndWait      byte = 0xb
	ServerErr         byte = 0xF
)

var (
	ErrCloseAfterReply   = &Error{_code: 0x1}
	ErrExpectUnsupported = &Error{_code: 0x2, _msg: "417|"}
	ErrEarlyClose        = &Error{_code: 0x3}
	ErrReadCloseBody     = &Error{_code: 0x4}
	ErrTooLarge          = &Error{_code: 0x8, _msg: "413|"}
	ErrMaxSizeAndClose   = &Error{_code: 0x9}
	ErrCloseAndWait      = &Error{_code: 0xb}
	ErrInternalServer    = &Error{_code: 0xf, _msg: "500|"}
)

var errStreamNotReadable = errors.New("http request stream is not readable")

type Error struct {
	_code byte
	_msg  string
}

func (t *Error) Ctor() {}

func (t *Error) Ctor_(code byte, msg string) {
	t._code = code
	t._msg = msg
}
func (t *Error) Code() byte {
	return t._code
}
func (t *Error) Error() string {
	return t._msg
}

type HttpRequestStream struct {
	IO.StreamBase
	S                    *HttpStreamReader
	R                    *bufio.Reader
	MaxHeaderCount       int
	MaxRequestBufferSize int64
	_mu                  sync.Mutex
	_wmu                 sync.Mutex
	_errMu               sync.Mutex
	_r                   bool
	_upgrading           bool
	_b                   byte
	_bodyErr             error
	_peekTask            threading.TaskAny[error]
}

func (t *HttpRequestStream) Ctor() {
	t.S = nil
	t._r = true
	t._upgrading = false
	t._b = 0
	t._bodyErr = nil
}
func (t *HttpRequestStream) Ctor_(c *HttpStreamReader, maxHeader int, maxBuffer int64) {
	t.Ctor()
	t.S = c
	t.MaxHeaderCount = maxHeader
	t.MaxRequestBufferSize = maxBuffer
	if t.R != nil {
		t.R.Reset(c)
	} else {
		t.R = bufio.NewReader(c)
	}
}

// ResetForNextRequest 清理单请求状态，同时保留 bufio.Reader 中已经预读的
// keep-alive 下一请求字节。不能在这里调用 bufio.Reader.Reset，否则会丢失
// _hasByte/预读数据之后无法恢复的字节。
func (t *HttpRequestStream) ResetForNextRequest() {
	if t == nil {
		return
	}
	t._mu.Lock()
	t._r = true
	t._upgrading = false
	t._mu.Unlock()
	t._wmu.Lock()
	t._b = 0
	t._wmu.Unlock()
	t._errMu.Lock()
	t._bodyErr = nil
	t._errMu.Unlock()
}

func (t *HttpRequestStream) Writeable() bool {
	return true
}
func (t *HttpRequestStream) Seekable() bool {
	return false
}
func (t *HttpRequestStream) Readable() bool {
	return t._r && !t._upgrading
}
func (t *HttpRequestStream) CanTimeout() bool {
	return true
}

func (t *HttpRequestStream) ReadTimeout() core.Property[time.Duration] {
	return t.S.ReadTimeout()
}
func (t *HttpRequestStream) Read(p []byte) (n int, err error) {
	if !t.Readable() || t.R == nil {
		return 0, errStreamNotReadable
	}
	return t.R.Read(p)
}

func (t *HttpRequestStream) ReadAsync(buffer []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if !t.Readable() || t.R == nil || t.S == nil {
		return threading.FromResult(errStreamNotReadable)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		r := states[0].(*bufio.Reader)
		p := states[1].([]byte)
		_, err := io.ReadFull(r, p)
		return err
	}, cancellationToken, t.R, buffer)
}

func (t *HttpRequestStream) ReadByte() (byte, error) {
	if !t.Readable() || t.R == nil {
		return 0, errStreamNotReadable
	}
	return t.R.ReadByte()
}
func (t *HttpRequestStream) ReadSectionAsync(_ []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if !t.Readable() || t.S == nil {
		return threading.FromResult(errStreamNotReadable)
	}
	return t.S.ReadSectionAsync(nil, offset, count, cancellationToken)
}
func (t *HttpRequestStream) WriteByte(b byte) error {
	t._wmu.Lock()
	defer t._wmu.Unlock()
	t._b = b
	return nil
}

func (t *HttpRequestStream) Write(p []byte) (int, error) {
	t._wmu.Lock()
	defer t._wmu.Unlock()
	if t.S == nil {
		return 0, io.ErrClosedPipe
	}
	return t.S.C.Write(p)
}

func (t *HttpRequestStream) Peek(n int) ([]byte, error) {
	if !t.Readable() || t.R == nil {
		return nil, errStreamNotReadable
	}
	return t.R.Peek(n)
}

// PeekAsync 通过请求自己的 bufio.Reader 异步预读，保证预读字节与后续
// 请求解析共享同一缓冲区。不能直接读取底层连接，否则与 bufio 已缓冲的
// 数据并发时会把下一请求的首字节错位到再下一个请求。
func (t *HttpRequestStream) PeekAsync(n int, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if t == nil || !t.Readable() || t.R == nil {
		return threading.FromResult(errStreamNotReadable)
	}
	if n <= 0 {
		return threading.FromResult[error](nil)
	}
	t._mu.Lock()
	if t._peekTask != nil {
		task := t._peekTask
		t._mu.Unlock()
		return task
	}
	t._mu.Unlock()

	generation := uint64(0)
	if t.S != nil {
		generation = t.S.LifetimeGeneration()
	}
	task := threading.RunTaskAny[error](func(states ...any) error {
		reader := states[0].(*bufio.Reader)
		count := states[1].(int)
		_, err := reader.Peek(count)
		if err != nil {
			if netErr, ok := err.(net.Error); !ok || !netErr.Timeout() {
				t.S.CancelLifetimeAt(generation)
			}
		}
		if t.S != nil {
			t.S.finishRead()
		}
		return err
	}, cancellationToken, t.R, n)

	t._mu.Lock()
	if t._peekTask == nil {
		t._peekTask = task
	}
	current := t._peekTask
	t._mu.Unlock()
	return current
}

// FinishPeek 等待异步预读退出，并把 bufio 中可能残留的粘性读取错误清掉。
// 已有缓冲字节会原样保留在重建的读取器前面，避免丢失下一条请求的数据。
func (t *HttpRequestStream) FinishPeek() {
	if t == nil {
		return
	}
	t._mu.Lock()
	task := t._peekTask
	t._peekTask = nil
	t._mu.Unlock()
	if task != nil {
		if t.S != nil {
			// 任务可能尚未真正进入 net.Conn.Read；先设置到期时间，确保它
			// 启动后不会在已经没有收尾等待者时永久阻塞。
			t.S.ReadTimeout().Set(-1)
		}
		task.Wait()
		if t.S != nil {
			t.S.ReadTimeout().Set(0)
		}
	}
	if t.R == nil || t.S == nil {
		return
	}
	buffered := t.R.Buffered()
	var prefix []byte
	if buffered > 0 {
		data, err := t.R.Peek(buffered)
		if err == nil {
			prefix = append(prefix, data...)
			_, _ = t.R.Discard(buffered)
		}
	}
	if len(prefix) == 0 {
		t.R.Reset(t.S)
		return
	}
	t.R.Reset(io.MultiReader(bytes.NewReader(prefix), t.S))
}
func (t *HttpRequestStream) CopyTo(writer io.Writer) (int64, error) {
	if !t.Readable() || t.R == nil {
		return 0, errStreamNotReadable
	}
	return io.Copy(writer, t.R)
}

// Close 返回需要关闭连接的错误
func (t *HttpRequestStream) Close() error {
	t._wmu.Lock()
	defer t._wmu.Unlock()
	switch t._b {
	case CloseAfterReply:
		return ErrCloseAfterReply
	case ExpectUnsupported:
		return ErrExpectUnsupported
	case EarlyClose:
		return ErrEarlyClose
	case ReadCloseBody:
		return ErrReadCloseBody
	case TooLarge:
		return ErrTooLarge
	case MaxSizeAndClose:
		return ErrMaxSizeAndClose
	case CloseAndWait:
		return ErrCloseAndWait
	case ServerErr:
		return ErrInternalServer
	default:
		return nil
	}
}

// CloseAsync 异步
func (t *HttpRequestStream) CloseAsync() threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		c := states[0].(*HttpConnectionStream)
		if c == nil {
			return io.ErrClosedPipe
		}
		return c.CloseWrite()
	}, nil, t.connection())
}
func (t *HttpRequestStream) Abort() {
	if t.S != nil {
		_ = t.S.Close()
	}
}

// BeginRequest 重置当前请求头的读取预算。每条 keep-alive 请求都必须重新开始，
// 防止连接累计字节耗尽 MaxRequestBufferSize。
func (t *HttpRequestStream) BeginRequest() {
	if t != nil && t.S != nil {
		t.S.BeginRequest(t.MaxRequestBufferSize)
	}
}

// EndRequestHeaders 标记请求头已解析完成，后续请求体不再消耗请求头预算。
func (t *HttpRequestStream) EndRequestHeaders() {
	if t != nil && t.S != nil {
		t.S.EndRequestHeaders()
	}
}

// AbortLifetime 取消当前请求的生命周期令牌。它不会直接关闭连接；连接收尾由
// Server.final 或停机流程统一完成。
func (t *HttpRequestStream) AbortLifetime() {
	if t == nil || t.S == nil {
		return
	}
	t.S.CancelLifetime()
}

// FailBody 在请求体读取失败、超时或客户端提前断开时标记连接必须关闭，并唤醒
// 可能阻塞在读取上的连接 worker。
func (t *HttpRequestStream) FailBody(err error) {
	if t == nil {
		return
	}
	t._errMu.Lock()
	if t._bodyErr == nil {
		t._bodyErr = err
	}
	t._errMu.Unlock()
	_ = t.WriteByte(CloseAndWait)
	if t.S != nil {
		t.S.ReadTimeout().Set(-1)
	}
	t.AbortLifetime()
}

// BodyError 返回请求体读取、超时或客户端提前断开时记录的首个错误。
func (t *HttpRequestStream) BodyError() error {
	if t == nil {
		return nil
	}
	t._errMu.Lock()
	defer t._errMu.Unlock()
	return t._bodyErr
}
func (t *HttpRequestStream) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	t._mu.Lock()
	defer t._mu.Unlock()
	if !t._r || t.S == nil || t.S.C == nil || t.S.C.C == nil {
		return nil, nil, errors.New("http hijack is not available")
	}
	t._r = false
	return t.S.C.C, bufio.NewReadWriter(t.R, bufio.NewWriter(t.S.C.C)), nil
}

// DetachForUpgrade 把 HTTP/1 读取权转移给协议升级流。它只返回已经缓存的
// 字节和原始连接，不保留 HttpRequestStream/HttpStreamReader 引用，避免请求
// 对象归还对象池后被升级连接继续使用。
func (t *HttpRequestStream) DetachForUpgrade() ([]byte, *HttpConnectionStream, error) {
	if t == nil || t.S == nil || t.R == nil {
		return nil, nil, errStreamNotReadable
	}

	t._mu.Lock()
	if !t._r || t._upgrading {
		t._mu.Unlock()
		return nil, nil, errStreamNotReadable
	}
	t._upgrading = true
	t._mu.Unlock()

	// 先停止可能正在进行的同步或异步读取，再读取 bufio 的已缓存内容。
	_ = t.S.Close()
	buffered := t.R.Buffered()
	var prefix []byte
	if buffered > 0 {
		data, err := t.R.Peek(buffered)
		if err != nil {
			t.restoreAfterDetachFailure()
			return nil, nil, err
		}
		prefix = append(prefix, data...)
		if _, err := t.R.Discard(buffered); err != nil {
			t.restoreAfterDetachFailure()
			return nil, nil, err
		}
	}

	pending, connection, err := t.S.Detach()
	if err != nil {
		t.restoreAfterDetachFailure()
		return nil, nil, err
	}
	prefix = append(prefix, pending...)

	t._mu.Lock()
	t._r = false
	t._upgrading = false
	t._mu.Unlock()
	return prefix, connection, nil
}

func (t *HttpRequestStream) restoreAfterDetachFailure() {
	t._mu.Lock()
	t._upgrading = false
	t._mu.Unlock()
}

func (t *HttpRequestStream) connection() *HttpConnectionStream {
	if t == nil || t.S == nil {
		return nil
	}
	return t.S.C
}
