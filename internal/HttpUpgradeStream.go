// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"time"
)
import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

var errUpgradeNotSeekable = errors.New("http upgrade stream is not seekable")

// HttpUpgradeStream 表示 HTTP/1 升级完成后的独占连接流。
//
// 读取使用新的 bufio.Reader，底层先消费 HTTP/1 解析器已经预读的 prefix，再
// 直接读取原始 HttpConnectionStream；写入、超时和关闭也直接操作原始连接。
// 因此升级后的业务帧不再经过 HttpStreamReader，也不受连接级 _remain 预算
// 限制。
type HttpUpgradeStream struct {
	IO.StreamBase
	_sm IO.Stream
	_r  *bufio.Reader
}

func (t *HttpUpgradeStream) Ctor() {
	t._sm = nil
	t._r = nil
}

func (t *HttpUpgradeStream) Ctor_(prefix []byte, stream IO.Stream) {
	t.Ctor()
	t._sm = stream
	if stream != nil {
		t._r = bufio.NewReader(io.MultiReader(bytes.NewReader(prefix), stream))
	}
}

func (t *HttpUpgradeStream) Writeable() bool {
	return t != nil && t._sm != nil
}

func (t *HttpUpgradeStream) Seekable() bool {
	return false
}

func (t *HttpUpgradeStream) Readable() bool {
	return t != nil && t._r != nil
}

func (t *HttpUpgradeStream) CanTimeout() bool {
	return t != nil && t._sm != nil
}

func (t *HttpUpgradeStream) ReadTimeout() core.Property[time.Duration] {
	if t == nil || t._sm == nil {
		return core.PropertyFactory(func() time.Duration { return 0 }, func(time.Duration) {})
	}
	return t._sm.ReadTimeout()
}

func (t *HttpUpgradeStream) WriteTimeout() core.Property[time.Duration] {
	if t == nil || t._sm == nil {
		return core.PropertyFactory(func() time.Duration { return 0 }, func(time.Duration) {})
	}
	return t._sm.WriteTimeout()
}

func (t *HttpUpgradeStream) Close() error {
	if t == nil || t._sm == nil {
		return nil
	}
	return t._sm.Close()
}

func (t *HttpUpgradeStream) CloseAsync() threading.TaskAny[error] {
	if t == nil || t._sm == nil {
		return threading.FromResult[error](nil)
	}
	return t._sm.CloseAsync()
}

func (t *HttpUpgradeStream) Peek(n int) ([]byte, error) {
	if t == nil || t._r == nil {
		return nil, io.ErrClosedPipe
	}
	return t._r.Peek(n)
}

func (t *HttpUpgradeStream) Read(p []byte) (int, error) {
	if t == nil || t._r == nil {
		return 0, io.ErrClosedPipe
	}
	return t._r.Read(p)
}

func (t *HttpUpgradeStream) ReadAt(p []byte, offset int64) (n int, err error) {
	if t == nil || t._r == nil {
		return 0, io.ErrClosedPipe
	}
	if offset < 0 || offset > int64(^uint(0)>>1) {
		return 0, errUpgradeNotSeekable
	}
	if offset > 0 {
		if _, err = t._r.Discard(int(offset)); err != nil {
			return 0, err
		}
	}
	return t._r.Read(p)
}

func (t *HttpUpgradeStream) ReadByte() (byte, error) {
	if t == nil || t._r == nil {
		return 0, io.ErrClosedPipe
	}
	return t._r.ReadByte()
}

func (t *HttpUpgradeStream) ReadAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if len(p) == 0 {
		return threading.FromResult[error](nil)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpUpgradeStream)
		buffer := states[1].([]byte)
		_, err := io.ReadFull(s, buffer)
		return err
	}, cancellationToken, t, p)
}

func (t *HttpUpgradeStream) ReadSectionAsync(p []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if offset < 0 || count < 0 || offset > int64(len(p)) || count > int64(len(p))-offset {
		return threading.FromResult(errUpgradeNotSeekable)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpUpgradeStream)
		buffer := states[1].([]byte)
		if offset > 0 {
			if _, err := s._r.Discard(int(offset)); err != nil {
				return err
			}
		}
		_, err := io.ReadFull(s._r, buffer[:count])
		return err
	}, cancellationToken, t, p)
}

func (t *HttpUpgradeStream) Write(p []byte) (int, error) {
	if t == nil || t._sm == nil {
		return 0, io.ErrClosedPipe
	}
	return t._sm.Write(p)
}

func (t *HttpUpgradeStream) WriteAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpUpgradeStream)
		_, err := s.Write(p)
		return err
	}, cancellationToken, t)
}

func (t *HttpUpgradeStream) WriteByte(p byte) error {
	if t == nil || t._sm == nil {
		return io.ErrClosedPipe
	}
	return t._sm.WriteByte(p)
}

func (t *HttpUpgradeStream) WriteAt(p []byte, offset int64) (int, error) {
	if offset != 0 {
		return 0, errUpgradeNotSeekable
	}
	return t.Write(p)
}

func (t *HttpUpgradeStream) WriteSectionAsync(p []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if offset < 0 || count < 0 || offset > int64(len(p)) || count > int64(len(p))-offset {
		return threading.FromResult(errUpgradeNotSeekable)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpUpgradeStream)
		_, err := s.Write(p[offset : offset+count])
		return err
	}, cancellationToken, t)
}

// Flush 不需要处理：升级流直接写入原始连接，没有额外写缓冲。
func (t *HttpUpgradeStream) Flush() error {
	return nil
}

func (t *HttpUpgradeStream) FlushAsync(cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.FromResult[error](nil)
}

func (t *HttpUpgradeStream) Seek(int64, int) (int64, error) {
	return 0, errUpgradeNotSeekable
}

// RemoteAddr 返回升级连接的远端地址，供 HTTP/2 stream Feature 补齐连接信息。
func (t *HttpUpgradeStream) RemoteAddr() string {
	if t == nil || t._sm == nil {
		return ""
	}
	if source, ok := t._sm.(interface{ RemoteAddr() string }); ok {
		return source.RemoteAddr()
	}
	return ""
}

// LocalAddr 返回升级连接的本地地址，供 HTTP/2 stream Feature 补齐连接信息。
func (t *HttpUpgradeStream) LocalAddr() string {
	if t == nil || t._sm == nil {
		return ""
	}
	if source, ok := t._sm.(interface{ LocalAddr() string }); ok {
		return source.LocalAddr()
	}
	return ""
}
