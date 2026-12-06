// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import "C"
import (
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
	"unsafe"
)
import (
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

type closeWriter interface {
	CloseWrite() error
}
type HttpConnectionStream struct {
	IO.StreamBase
	C			net.Conn
	_1byte		[1]byte
	_rt			time.Duration
	_wt			time.Duration
	_tm			time.Time

}
func (t *HttpConnectionStream) Ctor() {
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
		return t._tm
	}, func(tm time.Time) {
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
		return t._rt
	}, func(v time.Duration) {
		switch {
		case v == 0:
			t.C.SetReadDeadline(time.Time{})
		case v > 0:
			t.C.SetReadDeadline(time.Now().Add(v))
		case v < 0:
			t.C.SetReadDeadline(nt)
		}
		t._rt = v
	})
}
func (t *HttpConnectionStream) WriteTimeout() core.Property[time.Duration] {
	return core.PropertyFactory(func() time.Duration {
		return t._wt
	}, func(v time.Duration) {
		switch {
		case v == 0:
			t.C.SetWriteDeadline(time.Time{})
		case v > 0:
			t.C.SetWriteDeadline(time.Now().Add(v))
		case v < 0:
			t.C.SetWriteDeadline(nt)
		}
		t._wt = v
	})
}

func (t *HttpConnectionStream) Read(p []byte) (n int, err error) {
	return t.C.Read(p)
}
func (t *HttpConnectionStream) ReadByte() (b byte, err error) {
	_, err = t.C.Read(t._1byte[:])
	*(*byte)(unsafe.Pointer(&b)) = t._1byte[0]
	return
}
func (t *HttpConnectionStream) ReadAt(p []byte, offset int64) (n int, err error) {
	 d := make([]byte, offset)
	_, err = t.Read(d)
	if err != nil {
		return 0, err
	}
	return t.Read(p)
}
func (t *HttpConnectionStream) ReadAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF21(func(s *HttpConnectionStream, a []byte) error {
		_, err := s.Read(a)
		return err
	}, cancellationToken, t, p)
}
func (t *HttpConnectionStream) ReadSectionAsync(p []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF41(func(s *HttpConnectionStream, a []byte, o, c int64) error {
		var err error
		r := make([]byte, c)
		_, err = t.ReadAt(r, o)
		if err != nil {
			return err
		}
		copy(p, r)
		return err
	}, cancellationToken, t, p, offset, count)
}
func (t *HttpConnectionStream) Write(p []byte) (int, error) {
	return t.C.Write(p)
}

func (t *HttpConnectionStream) WriteByte(p byte) error {
	_, err := t.C.Write([]byte{ p })
	return err
}
func (t *HttpConnectionStream) WriteAt(p []byte, offset int64) (n int, err error) {
	d := make([]byte, offset -1)
	n, err = t.Write(d)
	if err != nil {
		return 0, err
	}
	return t.Write(p)
}

func (t *HttpConnectionStream) WriteAsync(b []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF21(func(s *HttpConnectionStream, a []byte) error {
		_, err := s.Write(a)
		return err
	}, cancellationToken, t, b)
}
func (t *HttpConnectionStream) WriteSectionAsync(b []byte, offset, count int64, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF41(func(s *HttpConnectionStream, a []byte, o, c int64) error {
		_, err := s.WriteAt(a[:c], o)
		return err
	}, cancellationToken, t, b, offset, count)
}

func (t *HttpConnectionStream) Close() error {
	defer t.Dispose()
	return t.C.Close()
}

const rstAvoidanceDelay time.Duration = 500 * time.Millisecond
func (t *HttpConnectionStream) CloseWrite() error {
	defer time.Sleep(rstAvoidanceDelay)
	if tcp, ok := t.C.(closeWriter); ok {
		return tcp.CloseWrite()
	}
	return nil
}
func (t *HttpConnectionStream) CloseAsync() threading.TaskAny[error] {
	return threading.RunTaskF11(func(s *HttpConnectionStream) error {
		return s.C.Close()
	}, nil, t)
}

func (t *HttpConnectionStream) RemoteAddr() string {
	return t.C.RemoteAddr().String()
}

func (t *HttpConnectionStream) LocalAddr() string {
	return t.C.LocalAddr().String()
}

func (t *HttpConnectionStream) Dispose() {
	t.C = nil
}

const ErrorHeaders = "\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\nServer:" + Version + "\r\n\r\n"
func HandleError(c *HttpConnectionStream, err error) {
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
		fmt.Fprintf(c, "HTTP/1.1 %d %s%s%s", i, status.CodeDescription[i], ErrorHeaders, msg)
		return
	case ignore(err):
		return
	default:
		fmt.Fprintf(c, "HTTP/1.1 %d %s%s%s", 400, status.CodeDescription[400], ErrorHeaders, status.CodeDescription[400])
	}
}