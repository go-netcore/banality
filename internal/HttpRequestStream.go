// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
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
	CloseAfterReply		byte = 0x1
	ExpectUnsupported	byte = 0x2
	EarlyClose			byte = 0x3
	ReadCloseBody		byte = 0x4
	TooLarge			byte = 0x8
	MaxSizeAndClose		byte = 0x9
	CloseAndWait		byte = 0xb
	ServerErr			byte = 0xF
)
var (
	ErrCloseAfterReply		= &Error{ _code: 0x1 }
	ErrExpectUnsupported	= &Error{ _code: 0x2, _msg: "417|"}
	ErrEarlyClose			= &Error{ _code: 0x3 }
	ErrReadCloseBody    	= &Error{ _code: 0x4 }
	ErrTooLarge				= &Error{ _code: 0x8, _msg: "413|" }
	ErrMaxSizeAndClose		= &Error{ _code: 0x9 }
	ErrCloseAndWait			= &Error{ _code: 0xb }
	ErrInternalServer		= &Error{ _code: 0xf, _msg: "500|" }
)

type Error struct {
	_code	byte
	_msg	string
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
	S						*HttpStreamReader
	R						*bufio.Reader
	MaxHeaderCount			int
	MaxRequestBufferSize	int64
	_mu						sync.Mutex
	_wmu					sync.Mutex
	_r						bool
	_b						byte
}

func (t *HttpRequestStream) Ctor() {
	t.S = nil
	t._r = true
	t._b = 0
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

func (t *HttpRequestStream) Writeable() bool {
	return true
}
func (t *HttpRequestStream) Seekable() bool {
	return false
}
func (t *HttpRequestStream) Readable() bool {
	return t._r
}
func (t *HttpRequestStream) CanTimeout() bool {
	return true
}

func (t *HttpRequestStream) ReadTimeout() core.Property[time.Duration] {
	return t.S.ReadTimeout()
}
func (t *HttpRequestStream) Read(p []byte) (n int, err error) {
	if !t.Readable() { panic("stream not allowed read operation") }
	return t.R.Read(p)
}

func (t *HttpRequestStream) ReadByte() (byte, error) {
	return t.R.ReadByte()
}
func (t *HttpRequestStream) ReadSectionAsync(_ []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if !t.Readable() { panic("stream not allowed read operation") }
	return t.S.ReadSectionAsync(nil, offset, count, cancellationToken)
}
func (t *HttpRequestStream) WriteByte(b byte) error {
	t._wmu.Lock()
	defer t._wmu.Unlock()
	t._b |= b
	return nil
}

func (t *HttpRequestStream) Write(p []byte) (int, error) {
	return t.S.C.Write(p)
}

func (t *HttpRequestStream) Peek(n int) ([]byte, error) {
	if !t.Readable() { panic("stream not allowed read operation") }
	return t.R.Peek(n)
}
func (t *HttpRequestStream) CopyTo(writer io.Writer) (int64, error) {
	if !t.Readable() { panic("stream not allowed read operation") }
	return io.Copy(writer, t.R)
}
//Close 返回需要关闭连接的错误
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
//CloseAsync 异步
func (t *HttpRequestStream) CloseAsync() threading.TaskAny[error] {
	return threading.RunTaskF11(func(c *HttpConnectionStream) error {
		return c.CloseWrite()
	}, nil, t.S.C)
}
func (t *HttpRequestStream) Abort() {
	t.S.Close()
}
func (t *HttpRequestStream) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if t.S._finish.Load() {
		return nil, nil, errors.New("http Hijack called after serve finished")
	}
	t._mu.Lock()
	defer t._mu.Unlock()
	t._r = false
	return t.S.C.C, bufio.NewReadWriter(t.R, bufio.NewWriter(t.S.C)), nil
}