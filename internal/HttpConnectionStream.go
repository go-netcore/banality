// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

type closeWriter interface {
	CloseWrite() error
}

var errNonSeekable = errors.New("http connection stream is not seekable")

type HttpConnectionStream struct {
	IO.StreamBase
	C      net.Conn
	_1byte [1]byte
	_mu    sync.Mutex
	_rt    time.Duration
	_wt    time.Duration
	_tm    time.Time
}

func (t *HttpConnectionStream) Ctor() {
	t.C = nil
	t._rt = 0
	t._wt = 0
	t._tm = time.Now()
}

func (t *HttpConnectionStream) Ctor_(c net.Conn) {
	t.Ctor()
	t.C = c
}

func (t *HttpConnectionStream) Timestamp() core.Property[time.Time] {
	return core.PropertyFactory(func() time.Time {
		t._mu.Lock()
		defer t._mu.Unlock()
		return t._tm
	}, func(tm time.Time) {
		t._mu.Lock()
		defer t._mu.Unlock()
		t._tm = tm
	})
}

func (t *HttpConnectionStream) Writeable() bool {
	return true
}

func (t *HttpConnectionStream) Seekable() bool {
	return false
}

func (t *HttpConnectionStream) Readable() bool {
	return true
}

func (t *HttpConnectionStream) CanTimeout() bool {
	return true
}

func (t *HttpConnectionStream) ReadTimeout() core.Property[time.Duration] {
	return core.PropertyFactory(func() time.Duration {
		t._mu.Lock()
		defer t._mu.Unlock()
		return t._rt
	}, func(v time.Duration) {
		t._mu.Lock()
		defer t._mu.Unlock()
		if t.C == nil {
			return
		}
		switch {
		case v == 0:
			_ = t.C.SetReadDeadline(time.Time{})
		case v > 0:
			_ = t.C.SetReadDeadline(time.Now().Add(v))
		case v < 0:
			_ = t.C.SetReadDeadline(nt)
		}
		t._rt = v
	})
}

func (t *HttpConnectionStream) WriteTimeout() core.Property[time.Duration] {
	return core.PropertyFactory(func() time.Duration {
		t._mu.Lock()
		defer t._mu.Unlock()
		return t._wt
	}, func(v time.Duration) {
		t._mu.Lock()
		defer t._mu.Unlock()
		if t.C == nil {
			return
		}
		switch {
		case v == 0:
			_ = t.C.SetWriteDeadline(time.Time{})
		case v > 0:
			_ = t.C.SetWriteDeadline(time.Now().Add(v))
		case v < 0:
			_ = t.C.SetWriteDeadline(nt)
		}
		t._wt = v
	})
}

func (t *HttpConnectionStream) Read(p []byte) (n int, err error) {
	if t == nil || t.C == nil {
		return 0, io.ErrClosedPipe
	}
	return t.C.Read(p)
}

func (t *HttpConnectionStream) ReadByte() (byte, error) {
	if t == nil || t.C == nil {
		return 0, io.ErrClosedPipe
	}
	n, err := t.C.Read(t._1byte[:])
	if n == 0 {
		if err == nil {
			err = io.EOF
		}
		return 0, err
	}
	return t._1byte[0], nil
}

func (t *HttpConnectionStream) ReadAt(p []byte, offset int64) (n int, err error) {
	if offset < 0 {
		return 0, errNonSeekable
	}
	if offset > 0 {
		if _, err = io.CopyN(io.Discard, t, offset); err != nil {
			return 0, err
		}
	}
	return t.Read(p)
}

func (t *HttpConnectionStream) ReadAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpConnectionStream)
		a := states[1].([]byte)
		_, err := s.Read(a)
		return err
	}, cancellationToken, t, p)
}

func (t *HttpConnectionStream) ReadSectionAsync(p []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if offset < 0 || count < 0 || count > int64(len(p)) {
		return threading.FromResult(errNonSeekable)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpConnectionStream)
		a := states[1].([]byte)
		o := states[2].(int64)
		c := states[3].(int64)
		_, err := s.ReadAt(a[:c], o)
		return err
	}, cancellationToken, t, p, offset, count)
}

func (t *HttpConnectionStream) Write(p []byte) (int, error) {
	if t == nil || t.C == nil {
		return 0, io.ErrClosedPipe
	}
	return t.C.Write(p)
}

func (t *HttpConnectionStream) WriteByte(p byte) error {
	_, err := t.Write([]byte{p})
	return err
}

func (t *HttpConnectionStream) WriteAt(p []byte, offset int64) (n int, err error) {
	if offset != 0 {
		return 0, errNonSeekable
	}
	return t.Write(p)
}

func (t *HttpConnectionStream) WriteAsync(b []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpConnectionStream)
		a := states[1].([]byte)
		_, err := s.Write(a)
		return err
	}, cancellationToken, t, b)
}

func (t *HttpConnectionStream) WriteSectionAsync(b []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if offset < 0 || count < 0 || count > int64(len(b)) {
		return threading.FromResult(errNonSeekable)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpConnectionStream)
		a := states[1].([]byte)
		o := states[2].(int64)
		c := states[3].(int64)
		_, err := s.WriteAt(a[:c], o)
		return err
	}, cancellationToken, t, b, offset, count)
}

func (t *HttpConnectionStream) Close() error {
	if t == nil || t.C == nil {
		return nil
	}
	return t.C.Close()
}

const rstAvoidanceDelay time.Duration = 500 * time.Millisecond

func (t *HttpConnectionStream) CloseWrite() error {
	if t == nil || t.C == nil {
		return nil
	}
	if tcp, ok := t.C.(closeWriter); ok {
		err := tcp.CloseWrite()
		if err == nil {
			time.Sleep(rstAvoidanceDelay)
		}
		return err
	}
	return nil
}

func (t *HttpConnectionStream) CloseAsync() threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpConnectionStream)
		return s.Close()
	}, nil, t)
}

func (t *HttpConnectionStream) RemoteAddr() string {
	if t == nil || t.C == nil || t.C.RemoteAddr() == nil {
		return ""
	}
	return t.C.RemoteAddr().String()
}

func (t *HttpConnectionStream) LocalAddr() string {
	if t == nil || t.C == nil || t.C.LocalAddr() == nil {
		return ""
	}
	return t.C.LocalAddr().String()
}

func (t *HttpConnectionStream) Dispose() {
	if t == nil {
		return
	}
	_ = t.Close()
}

const ErrorHeaders = "\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\nServer:" + Version + "\r\n\r\n"

func HandleError(c *HttpConnectionStream, err error) {
	if c == nil || err == nil {
		return
	}
	code, msg, ok := strings.Cut(err.Error(), "|")
	ignore := func(err error) bool {
		if err == io.EOF {
			return true
		}
		if e, o := err.(net.Error); o && e.Timeout() {
			return true
		}
		if e, o := err.(*net.OpError); o && e.Op == "read" {
			return true
		}
		return false
	}
	i, e := strconv.Atoi(code)
	switch {
	case ok && e == nil:
		_, _ = fmt.Fprintf(c, "HTTP/1.1 %d %s%s%s", i, status.CodeDescription[i], ErrorHeaders, msg)
	case ignore(err):
		return
	default:
		_, _ = fmt.Fprintf(c, "HTTP/1.1 %d %s%s%s", 400, status.CodeDescription[400], ErrorHeaders, status.CodeDescription[400])
	}
}

// HandleErrorIfResponseNotStarted 只在响应尚未开始时写错误状态行。响应头或
// 部分 body 已经发送后，追加第二个 HTTP 响应会破坏 framing，此时调用方必须
// 直接关闭连接。
func HandleErrorIfResponseNotStarted(c *HttpConnectionStream, response features.IHttpResponseBodyFeature, err error) {
	if response != nil && response.HasStarted() {
		return
	}
	HandleError(c, err)
}
