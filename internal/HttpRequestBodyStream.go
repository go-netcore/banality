// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/textproto"
	"sync"
	"sync/atomic"
	"time"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection/generic"
	"github.com/go-netcore/core/threading"
)

var rbp = sync.Pool{New: func() any { return make([]byte, 0)} }

type HttpRequestBodyStream struct {
	IO.StreamBase
	S			IO.Stream
	R			io.Reader
	F			features.IHttpRequestFeature
	MaxSize		int64
	_mu			sync.Mutex
	C			bool
	_buffing	bool
	_closing	bool
	_closed		bool
	_EOF		bool
}

func (t *HttpRequestBodyStream) Ctor() {
}

func (t *HttpRequestBodyStream) Ctor_(stream IO.Stream, chunked bool, len int64) {
	t.Ctor()
	if !chunked {
		t.R = io.LimitReader(stream, len)
	}
	t.C = chunked
}


var semi = []byte(";")
func (t *HttpRequestBodyStream) chunk(p []byte, reader *bufio.Reader) (n int, e error) {
	var b [2]byte
	var u uint64 //unread
	var o bool
	for e == nil {
		if o {
			if n > 0 && reader.Buffered() < 2 {
				//已读取结束
				break
			}
			if _, e = io.ReadFull(reader, b[:2]); e == nil {
				if string(b[:]) != "\r\n" {
					e = errors.New("malformed chunked encoding")
					break
				}
			} else {
				if e == io.EOF {
					e = io.ErrUnexpectedEOF
				}
				break
			}
			o = false
		}
		if u == 0 {
			bl := reader.Buffered()
			ca := false
			if bl > 0 {
				peek, _ := reader.Peek(bl)
				ca = bytes.IndexByte(peek, '\n') >= 0
			}
			if n > 0 && !ca {
				break
			}
			var line []byte
			line, e = reader.ReadSlice('\n')
			if e != nil {
				if e == io.EOF {
					e = io.ErrUnexpectedEOF
				} else if e == bufio.ErrBufferFull {
					e = errors.New("line too long")
				}
			}
			if len(line) >= 4096 {
				e = errors.New("line too long")
			}
			for len(line) > 0  {
				if last := line[len(line) -1]; last == ' ' || last == '\t' || last == '\n' || last == '\r' {
					line = line[:len(line) -1]
				} else {
					break
				}
			}
			line, _, _ = bytes.Cut(line, semi)
			u, e = generic.StringValue(line).HexUnit()
			if e != nil {
				e = nil
				continue
			}
			if u == 0 {
				e = io.EOF
			}
			continue
		}
		if len(p) == 0 {
			break
		}
		buf := p
		if uint64(len(buf)) > u {
			buf = buf[:u]
		}
		var n0 int
		n0, e = reader.Read(buf)
		n += n0
		p = p[n0:]
		u -= uint64(n0)
		if u == 0 && e == nil {
			o = true
		} else if e == io.EOF {
			e = io.ErrUnexpectedEOF
		}
	}
	return n, e
}

var (
	_CRLFx2 			= []byte("\r\n\r\n")
	_EMPTY				= []byte("")
	_unexpectedEOF		= errors.New("http unexpected EOF reading trailer")
	_suspiciouslyLong	= errors.New("http suspiciously long trailer after chunked body")
)
func (t *HttpRequestBodyStream) trailer(reader *bufio.Reader) error {
	buf, err := reader.Peek(2)
	if bytes.Equal(buf, _CRLF) {
		reader.Discard(2)
		return nil
	}
	if len(buf) < 2 {
		return _unexpectedEOF
	}
	if err != nil {
		return err
	}
	for size := 4;;size++ {
		b, e := reader.Peek(size)
		if bytes.HasSuffix(b, _CRLFx2) {
			break
		}
		if e != nil {
			return _suspiciouslyLong
		}
	}
	h, e := textproto.NewReader(reader).ReadMIMEHeader()
	if e != nil {
		return e
	}
	trailer := header.DefaultHeader{}
	trailer.Store().Set(h)
	t.F.Headers().Get().Trailer().Set(trailer)
	return io.EOF
}
//var ErrReadCloseBody error = errors.New("http invalid Read on closed Body")
func (t *HttpRequestBodyStream) Read(p []uint8) (n int, err error) {
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._EOF {
		return 0, io.EOF
	}
	if t._closed {
		return 0, ErrReadCloseBody
	}
	if t.C {
		reader := t.R.(*bufio.Reader)
		n, err = t.chunk(p, reader)
		if t._EOF = err == io.EOF; t._EOF {
			if e := t.trailer(reader); e != nil {
				err = e
				t._EOF = false
				t._closed = true
			}
		}
	} else {
		n, err = t.R.Read(p)
		if err == nil && n > 0 {
			if lr, ok := t.R.(*io.LimitedReader); ok {
				switch {
				case lr.N > 0:
					err = io.ErrUnexpectedEOF
				default:
					err = io.EOF
					t._EOF = true
				}
			}
		}
	}

	if t._EOF {
		t.S.ReadSectionAsync(nil, 0, 1, nil)
	}
	return n, err
}
func (t *HttpRequestBodyStream) ReadAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if t._EOF {
		return threading.FromResult(errors.New("body is read end"))
	}
	return threading.RunTaskF11(func(a []byte) error {
		r, err := io.ReadAll(t)
		copy(a, r)
		return err
	}, cancellationToken, p)
}
func (t *HttpRequestBodyStream) ReadTimeout() core.Property[time.Duration] {
	return t.S.ReadTimeout()
}
func (t *HttpRequestBodyStream) WriteByte(b byte) error {
	return t.S.WriteByte(b)
}
func (t *HttpRequestBodyStream) Write(p []byte) (int, error) {
	return t.S.Write(p)
}
func (t *HttpRequestBodyStream) unread() int64 {
	if lr, ok := t.R.(*io.LimitedReader); ok {
		return lr.N
	}
	return -1
}

func (t *HttpRequestBodyStream) CopyTo(writer io.Writer) (int64, error) {
	if _, ok := t.S.Close().(server.IServerError); t.F.Headers().Get().ContentLength() == 0 || !ok {
		return -1, nil
	}
	t._mu.Lock()
	switch {
	case t._closed:
		if !t._EOF {
			_ = t.WriteByte(0x1)
		}
	case t.unread() >= t.MaxSize:
		//too large
		_ = t.WriteByte(0x9)
	default:
		t._mu.Unlock()
		n, err := io.CopyN(writer, t, t.MaxSize+1)
		switch err {
		case nil:
			_ = t.S.WriteByte(0x9)
		case ErrReadCloseBody:
		case io.EOF:
			err = t.Close()
			if err != nil {
				_ = t.WriteByte(0x1)
			}
		default:
			_ = t.WriteByte(0x1)
		}
		return n, err
	}
	t._mu.Unlock()
	return -1, nil
}
func (t *HttpRequestBodyStream) Close() error {
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._closed {
		return nil
	}
	var err error
	if lr, ok := t.R.(*io.LimitedReader); ok && lr.N > t.MaxSize {
		_ = t.WriteByte(0x8)
	} else {
		var n int64
		if t._closed {
			return ErrReadCloseBody
		}
		t._mu.Unlock()
		n, err = io.CopyN(io.Discard, t, t.MaxSize)
		t._mu.Lock()
		if err == io.EOF {
			err = nil
		}
		if n == t.MaxSize {
			_ = t.WriteByte(0x8)
		}
	}
	t._closed = true
	return err
}


func (t *HttpRequestBodyStream) Writeable() bool {
	return false
}
func (t *HttpRequestBodyStream) Seekable() bool {
	return false
}
func (t *HttpRequestBodyStream) Readable() bool {
	return true
}

type Http100ContinueStream struct {
	IO.Stream
	_r			atomic.Bool
	_c			atomic.Bool
	_e			atomic.Bool
}

func (t *Http100ContinueStream) Ctor() {}
func (t *Http100ContinueStream) Ctor_(r IO.Stream) {
	t.Stream = r
}
func (t *Http100ContinueStream) Read(p []byte) (n int, err error) {
	if t._c.Load() {
		return 0, ErrReadCloseBody
	}
	if !t._r.Swap(true) {
		t.Write([]byte("HTTP/1.1 100 Continue\r\n\r\n"))
	}
	n, err = t.Stream.Read(p)
	if err == io.EOF {
		t._e.Store(true)
	}
	return
}

func (t *Http100ContinueStream) Close() error {
	t._c.Store(true)
	return t.Stream.Close()
}

type EmptyBody struct{
	IO.StreamBase
}
func (EmptyBody) Read([]byte) (int, error)        { return 0, io.EOF }
func (EmptyBody) CopyTo(io.Writer) (int64, error) { return -1, nil }
func (EmptyBody) Close() error                    { return nil }
func (EmptyBody) Readable() bool                  { return false }


