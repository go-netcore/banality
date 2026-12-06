// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"time"
	"unsafe"
)
import (
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

type HttpUpgradeStream struct {
	IO.StreamBase
	_sm		IO.Stream
	_rw		*bufio.ReadWriter
}

func (t *HttpUpgradeStream) Ctor() {

}
func (t *HttpUpgradeStream) Ctor_(reader *HttpRequestStream, stream IO.Stream) {
	t._sm = stream
	t._rw = bufio.NewReadWriter(reader.R, bufio.NewWriter(stream))
}

func (t *HttpUpgradeStream) Writeable() bool {
	return true
}
func (t *HttpUpgradeStream) Seekable() bool {
	return true
}
func (t *HttpUpgradeStream) Readable() bool {
	return true
}
func (t *HttpUpgradeStream) CanTimeout() bool {
	return true
}
func (t *HttpUpgradeStream) ReadTimeout() core.Property[time.Duration] {
	return t._sm.ReadTimeout()
}
func (t *HttpUpgradeStream) WriteTimeout() core.Property[time.Duration] {
	return t._sm.WriteTimeout()
}
func (t *HttpUpgradeStream) Close() error {
	return t._sm.Close()
}
func (t *HttpUpgradeStream) CloseAsync() threading.TaskAny[error] {
	return t._sm.CloseAsync()
}

func (t *HttpUpgradeStream) Peek(n int) ([]byte, error) {
	return t._rw.Peek(n)
}

func (t *HttpUpgradeStream) Read(p []byte) (int, error) {
	return t._rw.Read(p)
}
func (t *HttpUpgradeStream)  ReadAt(p []byte, offset int64) (n int, err error) {
	n, err = t._rw.Discard(*(*int)(unsafe.Pointer(&offset)))
	if err != nil {
		return 0, err
	}
	return t._rw.Read(p)
}
func (t *HttpUpgradeStream) ReadByte() (byte, error) {
	return t._rw.ReadByte()
}
func (t *HttpUpgradeStream) Write(p []byte) (int, error) {
	return t._rw.Write(p)
}
func (t *HttpUpgradeStream) WriteAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF11(func(a []byte) error {
		_, err := t.Write(a)
		return err
	}, cancellationToken, p)
}
func (t *HttpUpgradeStream) WriteByte(p byte) error {
	return t._rw.WriteByte(p)
}
func (t *HttpUpgradeStream) Flush() error {
	return t._rw.Flush()
}
func (t *HttpUpgradeStream) FlushAsync(cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF11(func(s *HttpUpgradeStream) error {
		return s.Flush()
	}, cancellationToken, t)
}
func (t *HttpUpgradeStream) Seek(int64, int) (int64, error) {
	t._rw.Writer = bufio.NewWriter(t._sm)
	return 0, nil
}





