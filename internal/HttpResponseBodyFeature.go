// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/threading"
)

var (
	pool		= sync.Pool{ New: func() any { return bytes.NewBuffer(make([]byte, 0)) }}
)

type HttpResponseBodyFeature struct {
	F			features.IHttpResponseFeature																			// http响应体特征类实例
	_stream		IO.Stream
	_body		*bytes.Buffer
	_logger		features.IHttpLoggingFeature
	_mu			sync.Mutex
	_code		[3]byte
	_date		[29]byte
	_cl			int64
	_chunking	bool																									// 在HTTP/1.1或更高的版本中: 使用chunked编码模式时要避免EOF时关闭连接, 此字段用于指导以何种方式关闭连接
	_close		bool
	_started	bool
	_completed	bool
}

func (t *HttpResponseBodyFeature) Ctor() {
	t.F = nil
	t._chunking = false
	t._close = false
	t._started = false
	t._completed = false
}

func (t *HttpResponseBodyFeature) Ctor_(f features.IHttpResponseFeature, l features.IHttpLoggingFeature) {
	t.Ctor()
	t.F = f
	t._stream = t.F.Body().Get()
	t._body = pool.Get().(*bytes.Buffer)
	t._body.Reset()
	//t._chunking = t.F.Headers().ContainsValue(header.TransferEncoding, "chunked")
	t._logger = l
}

func (t *HttpResponseBodyFeature) AllowedBody() bool {
	code := t.F.StatusCode().Get()
	switch {
	case code >= 100 && code <= 199:
		return false
	case code == 204:
		return false
	case code == 304:
		return false
	}
	return true
}

func (t *HttpResponseBodyFeature) HasStarted() bool {
	t._mu.Lock()
	defer t._mu.Unlock()
	return t._started
}

func (t *HttpResponseBodyFeature) TakeWriter() features.IHttpResponseBodyWriterFeature {
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._started {
		panic("response has started, cannot take this response body writer")
	}
	t._started = true
	t._completed = true
	return &BodyWriter{t._stream, t.F }
}

func (t *HttpResponseBodyFeature) StartAsync(cancellationToken *threading.CancellationToken) threading.Task {
	return threading.RunTaskA1(func(p *HttpResponseBodyFeature) {
		p._mu.Lock()
		defer p._mu.Unlock()
		if !p._started {
			p._started = true
			if err := delegate(p); err != nil {
				panic("start response error: " + err.Error())
			}
		}
	}, cancellationToken, t)
}
const errorHeader = "\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\n\r\n"
func (t *HttpResponseBodyFeature) CompleteAsync() threading.Task {
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._completed { return threading.CompletedTask() }
	t._completed = true
	if !t._started {
		t._mu.Unlock()
		t.StartAsync(nil).Wait()
		t._mu.Lock()
	}
	if !t.AllowedBody() {
		t._body.Reset()
	}
	return t._stream.WriteAsync(t._body.Bytes(), nil).ContinueWithF21(func(err error, states ...any) error {
		if err != nil {
			t.F.RequestFeature().Stream().Get().WriteByte(0xF)
			return err
		}
		return t._stream.Close()
	}).ContinueWithF21(func(err error, states ...any) error {
		if err != nil { return err }
		return t._stream.Flush()
	}).ContinueWithA2(func(err error, states ...any) {
		if t._logger != nil {
			t._logger.Response(t.F.RequestFeature(), t.F)
		}
		pool.Put(t._body)
	})
}

func (t *HttpResponseBodyFeature) SendFileAsync(path string, offset, count int64, cancellationToken *threading.CancellationToken) threading.Task {
	//file, err := os.Open(path)
	//p, err := io.ReadAll(io.NewSectionReader(file, offset, count))
	return t._stream.WriteAsync(nil, cancellationToken)
}

func (t *HttpResponseBodyFeature) WriteBody(p []byte) (n int, err error) {
	t._mu.Lock()
	defer t._mu.Unlock()
	size := len(p)
	if size == 0 {
		return
	}
	if methods.IsHead(t.F.RequestFeature().Method().Get()) {
		return
	}
	if t._chunking {
		_, err = fmt.Fprintf(t._body, "%x\r\n", size)
		if err != nil {
			return -1, err
		}
	}
	n, err = t._body.Write(p)
	if t._chunking && err == nil {
		_, err = t._body.Write(_CRLF)
	}
	return
}

type ResponseHandler func(w *HttpResponseBodyFeature) error

var delegate ResponseHandler
var components collection.List[core.F11[ResponseHandler, ResponseHandler]]
func init() {
	components.Add(SetHeader)
	components.Add(Chunking)
	components.Add(WriteStatusLine)
	components.Add(WriteHeader)
	delegate = func(w *HttpResponseBodyFeature) error {
		_, _ = w.F.RequestFeature().Body().Get().CopyTo(io.Discard)
		return nil
	}
	components.Reverse().ForEach(func(_ int, k core.F11[ResponseHandler, ResponseHandler]) {
		delegate = k(delegate)
	})
}
const days = "SunMonTueWedThuFriSat"
const months = "JanFebMarAprMayJunJulAugSepOctNovDec"
func SetHeader(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		if !w.F.Headers().ContainsKey(header.Date) {
			t := time.Now().UTC()
			yy, mm, dd := t.Date()
			hh, mn, ss := t.Clock()
			day := days[3*t.Weekday():]
			mon := months[3*(mm-1):]
			d := append(w._date[:0],
				day[0], day[1], day[2], ',', ' ',
				byte('0'+dd/10), byte('0'+dd%10), ' ',
				mon[0], mon[1], mon[2], ' ',
				byte('0'+yy/1000), byte('0'+(yy/100)%10), byte('0'+(yy/10)%10), byte('0'+yy%10), ' ',
				byte('0'+hh/10), byte('0'+hh%10), ':',
				byte('0'+mn/10), byte('0'+mn%10), ':',
				byte('0'+ss/10), byte('0'+ss%10), ' ',
				'G', 'M', 'T')
			w.F.Headers().Date().Set([]string{ string(d) })
		}
		if w.F.RequestFeature().Stream().Get().Close() != nil {
			w.F.Headers().Connection().Set([]string{ "close"})
		}

		return next(w)
	}
}
func Chunking(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		major := w.F.RequestFeature().ProtoMajor().Get()
		minor := w.F.RequestFeature().ProtoMinor().Get()
		if major >= 1 && minor >= 1 {
			hasTE := w.F.Headers().ContainsValue(header.TransferEncoding, "chunked")
			if hasTE {
				w.F.Headers().Del(header.ContentLength)
				w._chunking = true
			}
		}
		method := w.F.RequestFeature().Method().Get()
		if methods.IsHead(method) || w._chunking || !w.AllowedBody() {
			w.F.Headers().Del(header.ContentLength)
		}
		return next(w)
	}
}
func WriteStatusLine(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		code := w.F.StatusCode().Get()
		w._stream.Write([]byte(w.F.RequestFeature().Protocol().Get()))
		w._stream.WriteByte(' ')
		w._stream.Write(strconv.AppendInt(w._code[:0], int64(code), 10))
		w._stream.WriteByte(' ')
		w._stream.Write([]byte(status.CodeDescription[code]))
		w._stream.Write(_CRLF)
		return next(w)
	}
}
var errWireHeader = errors.New("http format wire header error")
func WriteHeader(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error  {
		wire, err := w.F.Headers().ToString(map[string]bool{ header.Trailer: true })
		if err != nil {
			return errWireHeader
		}
		w._stream.Write([]byte(wire))
		if w._chunking {
			ts := w.F.Headers().Trailer().Get().Store().Get()
			tr := make([]string, 0)
			for k, _ := range ts {
				tr = append(tr, k)
			}
			h := header.Trailer + ": " + strings.Join(tr, ", ") + "\r\n"
			w._stream.Write(*(*[]byte)(unsafe.Pointer(&h)))
		}
		return next(w)
	}
}

// BodyWriter 用户接管response后使用的应答体WriteCloser
type BodyWriter struct {
	_stream		IO.Stream
	_res		features.IHttpResponseFeature
}

func (t *BodyWriter) Write(p []byte) (int, error) {
	return t._stream.Write(p)
}

func (t *BodyWriter) Flush() error {
	return t._stream.Flush()
}

func (t *BodyWriter) Close() error {
	return t._res.RequestFeature().Stream().Get().WriteByte(0x1)
}