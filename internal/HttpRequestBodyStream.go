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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)
import (
	http "github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/lex"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

var (
	errRequestBodyTooLarge = http.ErrRequestBodyTooLarge
	errMalformedChunk      = errors.New("malformed chunked encoding")
)

type HttpRequestBodyStream struct {
	IO.StreamBase
	S               IO.Stream
	R               io.Reader
	F               features.IHttpRequestFeature
	MaxSize         int64
	_mu             sync.Mutex
	C               bool
	_closing        bool
	_closed         bool
	_EOF            bool
	_read           int64
	_chunkRemaining uint64
	_chunkNeedCRLF  bool
}

func (t *HttpRequestBodyStream) Ctor() {
	t.S = nil
	t.R = nil
	t.F = nil
	t.MaxSize = 0
	t.C = false
	t._closing = false
	t._closed = false
	t._EOF = false
	t._read = 0
	t._chunkRemaining = 0
	t._chunkNeedCRLF = false
}

func (t *HttpRequestBodyStream) Ctor_(stream IO.Stream, chunked bool, length int64) {
	t.Ctor()
	t.S = stream
	t.C = chunked
	if chunked {
		t.R = bufio.NewReader(stream)
	} else {
		t.R = io.LimitReader(stream, length)
	}
}

func (t *HttpRequestBodyStream) chunkSize(reader *bufio.Reader) (uint64, error) {
	line, err := reader.ReadSlice('\n')
	if err != nil {
		if err == bufio.ErrBufferFull {
			return 0, errors.New("chunk size line too long")
		}
		if err == io.EOF {
			return 0, io.ErrUnexpectedEOF
		}
		return 0, err
	}
	if len(line) > 4096 {
		return 0, errors.New("chunk size line too long")
	}
	if !bytes.HasSuffix(line, []byte("\r\n")) {
		return 0, errMalformedChunk
	}
	size := line[:len(line)-2]
	if index := bytes.IndexByte(size, ';'); index >= 0 {
		size = size[:index]
	}
	if len(size) == 0 {
		return 0, errMalformedChunk
	}
	for _, c := range size {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return 0, errMalformedChunk
		}
	}
	value, err := strconv.ParseUint(string(size), 16, 64)
	if err != nil {
		return 0, errMalformedChunk
	}
	return value, nil
}

func (t *HttpRequestBodyStream) readChunked(p []byte) (int, error) {
	reader, ok := t.R.(*bufio.Reader)
	if !ok || reader == nil {
		return 0, errors.New("chunked body reader is not buffered")
	}
	if len(p) == 0 {
		return 0, nil
	}

	total := 0
	for total < len(p) {
		if t._chunkRemaining == 0 {
			if t._chunkNeedCRLF {
				var delimiter [2]byte
				if _, err := io.ReadFull(reader, delimiter[:]); err != nil {
					if err == io.EOF {
						err = io.ErrUnexpectedEOF
					}
					return total, err
				}
				if delimiter[0] != '\r' || delimiter[1] != '\n' {
					return total, errMalformedChunk
				}
				t._chunkNeedCRLF = false
			}

			size, err := t.chunkSize(reader)
			if err != nil {
				return total, err
			}
			if t.MaxSize > 0 && (size > uint64(t.MaxSize) || int64(size) > t.MaxSize-t._read) {
				return total, errRequestBodyTooLarge
			}
			if size == 0 {
				if err := t.trailer(reader); err != nil {
					return total, err
				}
				return total, io.EOF
			}
			t._chunkRemaining = size
			t._chunkNeedCRLF = true
		}

		want := len(p) - total
		if uint64(want) > t._chunkRemaining {
			want = int(t._chunkRemaining)
		}
		n, err := io.ReadFull(reader, p[total:total+want])
		total += n
		t._read += int64(n)
		t._chunkRemaining -= uint64(n)
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return total, err
		}
	}
	return total, nil
}

const (
	maxTrailerBytes  = 64 << 10
	maxTrailerFields = 100
)

var (
	_unexpectedEOF      = errors.New("http unexpected EOF reading trailer")
	errMalformedTrailer = errors.New("http malformed trailer")
	errTrailerTooLarge  = errors.New("http trailer exceeds size limit")
)

func (t *HttpRequestBodyStream) trailer(reader *bufio.Reader) error {
	buf, err := reader.Peek(2)
	if len(buf) < 2 {
		return _unexpectedEOF
	}
	if err != nil {
		return err
	}
	if bytes.Equal(buf, _CRLF) {
		_, _ = reader.Discard(2)
		return nil
	}

	h := make(textproto.MIMEHeader)
	total := 0
	fields := 0
	for {
		line, err := reader.ReadSlice('\n')
		if err != nil {
			if err == bufio.ErrBufferFull {
				return errTrailerTooLarge
			}
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return _unexpectedEOF
			}
			return err
		}
		total += len(line)
		if total > maxTrailerBytes {
			return errTrailerTooLarge
		}
		if !bytes.HasSuffix(line, []byte("\r\n")) {
			return errMalformedTrailer
		}
		line = line[:len(line)-2]
		if len(line) == 0 {
			break
		}
		if line[0] == ' ' || line[0] == '\t' {
			return errMalformedTrailer
		}
		index := bytes.IndexByte(line, ':')
		if index <= 0 {
			return errMalformedTrailer
		}
		name := string(line[:index])
		if !lex.IsToken(name) {
			return errMalformedTrailer
		}
		value := strings.TrimSpace(string(line[index+1:]))
		for i := 0; i < len(value); i++ {
			if value[i] < 0x20 && value[i] != '\t' {
				return errMalformedTrailer
			}
		}
		fields++
		if fields > maxTrailerFields {
			return errTrailerTooLarge
		}
		key := textproto.CanonicalMIMEHeaderKey(name)
		h[key] = append(h[key], value)
	}
	if t.F == nil || t.F.Headers().Get() == nil {
		return nil
	}
	trailer := header.NewDefaultHeader()
	trailer.Store().Set(h)
	t.F.Headers().Get().Trailer().Set(trailer)
	return nil
}

func (t *HttpRequestBodyStream) Read(p []byte) (n int, err error) {
	if t == nil {
		return 0, io.EOF
	}
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._EOF {
		return 0, io.EOF
	}
	if t._closed {
		return 0, ErrReadCloseBody
	}
	if t.R == nil {
		return 0, io.EOF
	}
	t.refreshReadTimeout()

	if t.C {
		n, err = t.readChunked(p)
	} else {
		n, err = t.readBody(p)
		if lr, ok := t.R.(*io.LimitedReader); ok {
			if err == nil && lr.N == 0 {
				err = io.EOF
			} else if err == io.EOF && lr.N > 0 {
				err = io.ErrUnexpectedEOF
			}
		}
	}
	if err == io.EOF {
		t._EOF = true
	}
	if err == errRequestBodyTooLarge {
		_ = t.S.WriteByte(TooLarge)
	} else if err != nil && err != io.EOF {
		t.fail(err)
	}
	return n, err
}

func (t *HttpRequestBodyStream) refreshReadTimeout() {
	if t == nil || t.S == nil {
		return
	}
	timeout := t.ReadTimeout().Get()
	if timeout > 0 {
		t.ReadTimeout().Set(timeout)
	}
}

func (t *HttpRequestBodyStream) fail(err error) {
	if t == nil || t.S == nil || err == nil || err == io.EOF {
		return
	}
	if request, ok := t.S.(*HttpRequestStream); ok {
		request.FailBody(err)
		return
	}
	_ = t.S.WriteByte(CloseAndWait)
}

func (t *HttpRequestBodyStream) readBody(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if t.MaxSize <= 0 {
		return t.R.Read(p)
	}
	if t._read >= t.MaxSize {
		var probe [1]byte
		n, err := t.R.Read(probe[:])
		if n > 0 {
			return 0, errRequestBodyTooLarge
		}
		return 0, err
	}
	remaining := t.MaxSize - t._read
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := t.R.Read(p)
	t._read += int64(n)
	return n, err
}

func (t *HttpRequestBodyStream) ReadAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	if t == nil {
		return threading.FromResult(io.EOF)
	}
	if len(p) == 0 {
		return threading.FromResult[error](nil)
	}
	return threading.RunTaskAny[error](func(states ...any) error {
		a := states[0].([]byte)
		_, err := io.ReadFull(t, a)
		return err
	}, cancellationToken, p)
}

func (t *HttpRequestBodyStream) ReadTimeout() core.Property[time.Duration] {
	if t.S == nil {
		return core.PropertyFactory(func() time.Duration { return 0 }, func(time.Duration) {})
	}
	return t.S.ReadTimeout()
}

func (t *HttpRequestBodyStream) WriteByte(b byte) error {
	if t.S == nil {
		return io.ErrClosedPipe
	}
	return t.S.WriteByte(b)
}

func (t *HttpRequestBodyStream) Write(p []byte) (int, error) {
	if t.S == nil {
		return 0, io.ErrClosedPipe
	}
	return t.S.Write(p)
}

func (t *HttpRequestBodyStream) unread() int64 {
	if lr, ok := t.R.(*io.LimitedReader); ok {
		return lr.N
	}
	return -1
}

func (t *HttpRequestBodyStream) CopyTo(writer io.Writer) (int64, error) {
	if t == nil || writer == nil {
		return 0, errors.New("http invalid request body copy")
	}
	if t.F == nil || t.F.Headers().Get().ContentLength() == 0 {
		return 0, nil
	}

	limit := t.MaxSize
	if limit <= 0 {
		return io.Copy(writer, t)
	}
	n, err := io.CopyN(writer, t, limit+1)
	if err == io.EOF {
		err = nil
	}
	if n > limit {
		_ = t.WriteByte(TooLarge)
		t.fail(errRequestBodyTooLarge)
		return n, errRequestBodyTooLarge
	}
	return n, err
}

func (t *HttpRequestBodyStream) Close() error {
	if t == nil {
		return nil
	}
	t._mu.Lock()
	if t._closed || t._closing || t._EOF {
		if !t._EOF {
			t._closed = true
		}
		t._mu.Unlock()
		return nil
	}
	t._closing = true
	limit := t.MaxSize
	t._mu.Unlock()

	var (
		n   int64
		err error
	)
	if limit <= 0 {
		n, err = io.Copy(io.Discard, t)
	} else {
		n, err = io.CopyN(io.Discard, t, limit+1)
		if err == io.EOF {
			err = nil
		}
	}
	if lr, ok := t.R.(*io.LimitedReader); ok && lr.N > 0 && err == nil {
		// 非 chunked 请求体声明的长度尚未读完，客户端已经 EOF，绝不能把
		// 半截请求当成成功请求继续复用连接。
		err = io.ErrUnexpectedEOF
	}

	t._mu.Lock()
	if n > limit && limit > 0 {
		_ = t.WriteByte(TooLarge)
		err = errRequestBodyTooLarge
	}
	t._closing = false
	t._closed = true
	t._mu.Unlock()
	if err != nil && err != io.EOF {
		t.fail(err)
	}
	return err
}

func (t *HttpRequestBodyStream) Writeable() bool {
	return false
}

func (t *HttpRequestBodyStream) Seekable() bool {
	return false
}

func (t *HttpRequestBodyStream) Readable() bool {
	return t != nil && !t._closed
}

type Http100ContinueStream struct {
	IO.Stream
	_r atomic.Bool
	_c atomic.Bool
	_e atomic.Bool
}

func (t *Http100ContinueStream) Ctor() {}

func (t *Http100ContinueStream) Ctor_(r IO.Stream) {
	t.Stream = r
}

func (t *Http100ContinueStream) Read(p []byte) (n int, err error) {
	if t == nil || t.Stream == nil {
		return 0, io.EOF
	}
	if t._c.Load() {
		return 0, ErrReadCloseBody
	}
	if !t._r.Swap(true) {
		_, _ = t.Write([]byte("HTTP/1.1 100 Continue\r\n\r\n"))
	}
	n, err = t.Stream.Read(p)
	if err == io.EOF {
		t._e.Store(true)
	}
	return n, err
}

func (t *Http100ContinueStream) Close() error {
	if t == nil || t.Stream == nil {
		return nil
	}
	t._c.Store(true)
	return t.Stream.Close()
}

type EmptyBody struct {
	IO.StreamBase
}

func (EmptyBody) Read([]byte) (int, error)        { return 0, io.EOF }
func (EmptyBody) CopyTo(io.Writer) (int64, error) { return 0, nil }
func (EmptyBody) Close() error                    { return nil }
func (EmptyBody) Readable() bool                  { return false }
