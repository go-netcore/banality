// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bytes"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/http/status"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
)

var responseBufferPool = sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 0)) }}

type HttpResponseBodyFeature struct {
	F          features.IHttpResponseFeature
	_stream    IO.Stream
	_body      *bytes.Buffer
	_logger    features.IHttpLoggingFeature
	_mu        sync.Mutex
	_code      [3]byte
	_date      [29]byte
	_cl        int64
	_chunking  bool
	_close     bool
	_started   bool
	_completed bool
}

func (t *HttpResponseBodyFeature) Ctor() {
	t.F = nil
	t._stream = nil
	t._body = nil
	t._logger = nil
	t._cl = 0
	t._chunking = false
	t._close = false
	t._started = false
	t._completed = false
}

func (t *HttpResponseBodyFeature) Ctor_(f features.IHttpResponseFeature, l features.IHttpLoggingFeature) {
	t.Ctor()
	t.F = f
	if f != nil {
		t._stream = f.Body().Get()
	}
	t._body = responseBufferPool.Get().(*bytes.Buffer)
	t._body.Reset()
	t._logger = l
}

func (t *HttpResponseBodyFeature) AllowedBody() bool {
	if t == nil || t.F == nil {
		return false
	}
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
	if t == nil {
		return false
	}
	t._mu.Lock()
	defer t._mu.Unlock()
	return t._started
}

func (t *HttpResponseBodyFeature) TakeWriter() features.IHttpResponseBodyWriterFeature {
	if t == nil {
		return nil
	}
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._started || t.F == nil || t._stream == nil {
		return nil
	}
	t._started = true
	t._completed = true
	if t._body != nil {
		responseBufferPool.Put(t._body)
		t._body = nil
	}
	return &BodyWriter{t._stream, t.F}
}

func (t *HttpResponseBodyFeature) StartAsync(cancellationToken *threading.CancellationToken) threading.Task {
	return threading.RunTaskWithError(func(states ...any) error {
		p := states[0].(*HttpResponseBodyFeature)
		if p == nil {
			return nil
		}
		p._mu.Lock()
		if p._started {
			p._mu.Unlock()
			return nil
		}
		p._started = true
		err := delegate(p)
		if err != nil {
			p.releaseBodyLocked()
			p._completed = true
			p.markFailedLocked()
		} else if p._body != nil && p._body.Len() == 0 {
			responseBufferPool.Put(p._body)
			p._body = nil
		}
		p._mu.Unlock()
		if err != nil {
			p.logError("start response error: %s", err.Error())
			return err
		}
		// StartAsync 的契约是立即提交响应头；必须刷新 bufio，而不是等到
		// CompleteAsync 或连接关闭时才把字节交给客户端。
		if stream, ok := p._stream.(*HttpResponseStream); ok {
			if flushErr := stream.Flush(); flushErr != nil {
				p.failResponse()
				p.logError("flush response headers error: %s", flushErr.Error())
				return flushErr
			}
		}
		// 响应头已经提交。请求体排空可能阻塞，必须在响应锁之外执行，并受
		// RequestBodyTimeout 的逐次读取期限约束。
		if drainErr := drainRequestBody(p); drainErr != nil {
			p.failResponse()
			p.logError("drain request body error: %s", drainErr.Error())
			return drainErr
		}
		return nil
	}, cancellationToken, t)
}

func (t *HttpResponseBodyFeature) logError(format string, args ...any) {
	if t != nil && t._logger != nil {
		if logger, ok := t._logger.(interface {
			Log(logging.LogLevel, string, ...any)
		}); ok {
			logger.Log(logging.ERROR, format, args...)
		}
	}
}

func (t *HttpResponseBodyFeature) CompleteAsync() threading.Task {
	if t == nil {
		return threading.CompletedTask()
	}
	return threading.RunTaskWithError(func(states ...any) error {
		p := states[0].(*HttpResponseBodyFeature)
		p._mu.Lock()
		if p._completed {
			p._mu.Unlock()
			return nil
		}
		p._completed = true
		if !p._started {
			p._started = true
			p.prepareContentLengthLocked()
			if err := delegate(p); err != nil {
				p.releaseBodyLocked()
				p.markFailedLocked()
				p._mu.Unlock()
				p.logError("complete response headers error: %s", err.Error())
				return err
			}
		}
		body := p._body
		p._body = nil
		stream := p._stream
		response := p.F
		p._mu.Unlock()

		if stream == nil {
			if body != nil {
				responseBufferPool.Put(body)
			}
			return nil
		}

		if err := drainRequestBody(p); err != nil {
			p.failResponse()
			if body != nil {
				responseBufferPool.Put(body)
			}
			p.logError("drain request body error: %s", err.Error())
			return err
		}

		payload := []byte(nil)
		if body != nil && response != nil && response.RequestFeature() != nil && !methods.IsHead(response.RequestFeature().Method().Get()) {
			payload = body.Bytes()
		}
		var err error
		if responseStream, ok := stream.(*HttpResponseStream); ok {
			err = responseStream.writePayload(payload)
		} else {
			_, err = stream.Write(payload)
		}
		if err == nil {
			err = stream.Close()
		}
		if err == nil {
			err = stream.Flush()
		}
		if body != nil {
			responseBufferPool.Put(body)
		}
		if err != nil {
			p.failResponse()
			p.logError("complete response error: %s", err.Error())
			return err
		}
		if p._logger != nil && response != nil {
			p._logger.Response(response.RequestFeature(), response)
		}
		return nil
	}, nil, t)
}

func (t *HttpResponseBodyFeature) releaseBodyLocked() {
	if t._body != nil {
		responseBufferPool.Put(t._body)
		t._body = nil
	}
}

func (t *HttpResponseBodyFeature) markFailedLocked() {
	if t == nil {
		return
	}
	if request := requestStream(t); request != nil {
		_ = request.WriteByte(ServerErr)
	}
}

func (t *HttpResponseBodyFeature) failResponse() {
	if t == nil {
		return
	}
	t._mu.Lock()
	t.markFailedLocked()
	t._mu.Unlock()
}

func drainRequestBody(w *HttpResponseBodyFeature) error {
	if w == nil || w.F == nil || w.F.RequestFeature() == nil || w.F.RequestFeature().Body().Get() == nil {
		return nil
	}
	body := w.F.RequestFeature().Body().Get()
	if !body.Readable() {
		return nil
	}
	return body.Close()
}

func (t *HttpResponseBodyFeature) prepareContentLengthLocked() {
	if t.F == nil || t._body == nil {
		return
	}
	if !t.AllowedBody() {
		return
	}
	if t.F.Headers().ContainsKey(header.TransferEncoding) {
		return
	}
	if t.F.RequestFeature() != nil && methods.IsHead(t.F.RequestFeature().Method().Get()) && t.F.Headers().ContainsKey(header.ContentLength) {
		return
	}
	t.F.Headers().Set(header.ContentLength, strconv.Itoa(t._body.Len()))
}

func (t *HttpResponseBodyFeature) SendFileAsync(path string, offset, count int64, cancellationToken *threading.CancellationToken) threading.Task {
	return threading.RunTaskWithError(func(states ...any) error {
		filePath := states[0].(string)
		off := states[1].(int64)
		length := states[2].(int64)
		if t == nil || filePath == "" || off < 0 {
			return errors.New("http invalid send file arguments")
		}
		file, err := os.Open(filePath)
		if err != nil {
			return err
		}
		defer file.Close()
		if length < 0 {
			info, err := file.Stat()
			if err != nil {
				return err
			}
			length = info.Size() - off
		}
		if length == 0 {
			t.CompleteAsync().Wait()
			return nil
		}
		reader := io.NewSectionReader(file, off, length)
		buffer := make([]byte, 32<<10)
		for {
			n, readErr := reader.Read(buffer)
			if n > 0 {
				if _, err := t.WriteBody(buffer[:n]); err != nil {
					return err
				}
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				return readErr
			}
		}
		t.CompleteAsync().Wait()
		return nil
	}, cancellationToken, path, offset, count)
}

func (t *HttpResponseBodyFeature) WriteBody(p []byte) (n int, err error) {
	if t == nil {
		return 0, io.ErrClosedPipe
	}
	t._mu.Lock()
	defer t._mu.Unlock()
	if t._completed {
		return 0, io.ErrClosedPipe
	}
	size := len(p)
	if size == 0 {
		return 0, nil
	}
	if t.F == nil || !t.AllowedBody() {
		return 0, nil
	}
	if t._started && t._body == nil {
		return t.writeStartedLocked(p)
	}
	if t._body == nil {
		return 0, io.ErrClosedPipe
	}
	return t._body.Write(p)
}

// writeStartedLocked 在响应头提交后直接写入底层流，避免继续累计完整响应体。
// 调用方必须持有 t._mu，以保证流式写入与 CompleteAsync 串行执行。
func (t *HttpResponseBodyFeature) writeStartedLocked(p []byte) (int, error) {
	if t._stream == nil {
		return 0, io.ErrClosedPipe
	}
	if t.F != nil && t.F.RequestFeature() != nil && methods.IsHead(t.F.RequestFeature().Method().Get()) {
		return len(p), nil
	}
	if !t._chunking {
		n, err := t._stream.Write(p)
		if err != nil {
			t.markFailedLocked()
		}
		return n, err
	}

	var size [32]byte
	header := strconv.AppendInt(size[:0], int64(len(p)), 16)
	header = append(header, '\r', '\n')
	if _, err := t._stream.Write(header); err != nil {
		t.markFailedLocked()
		return 0, err
	}
	written, err := t._stream.Write(p)
	if err != nil {
		t.markFailedLocked()
		return written, err
	}
	if written != len(p) {
		t.markFailedLocked()
		return written, io.ErrShortWrite
	}
	if _, err = t._stream.Write(_CRLF); err != nil {
		t.markFailedLocked()
		return written, err
	}
	return written, nil
}

type ResponseHandler func(w *HttpResponseBodyFeature) error

var delegate ResponseHandler
var responseComponents collection.List[core.F11[ResponseHandler, ResponseHandler]]

func init() {
	responseComponents.Add(SetHeader)
	responseComponents.Add(Chunking)
	responseComponents.Add(WriteStatusLine)
	responseComponents.Add(WriteHeader)
	delegate = func(w *HttpResponseBodyFeature) error {
		return nil
	}
	responseComponents.Reverse().ForEach(func(_ int, k core.F11[ResponseHandler, ResponseHandler]) {
		delegate = k(delegate)
	})
}

const days = "SunMonTueWedThuFriSat"
const months = "JanFebMarAprMayJunJulAugSepOctNovDec"

func SetHeader(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		if w.F.Headers().Get(header.Date) == "" {
			now := time.Now().UTC()
			w.F.Headers().Date().Set([]string{now.Format("Mon, 02 Jan 2006 15:04:05 GMT")})
		}
		if stream := requestStream(w); stream != nil && stream.Close() != nil {
			w.F.Headers().Connection().Set([]string{"close"})
		}
		return next(w)
	}
}

func Chunking(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		if w.F == nil || w.F.RequestFeature() == nil {
			return next(w)
		}
		major := w.F.RequestFeature().ProtoMajor().Get()
		minor := w.F.RequestFeature().ProtoMinor().Get()
		http11 := major == 1 && minor >= 1
		method := w.F.RequestFeature().Method().Get()
		isHead := methods.IsHead(method)
		hasBody := w.AllowedBody() && !isHead
		hasChunked := containsToken(splitHeaderTokens(w.F.Headers().TransferEncoding().Get()), chunked)
		hasLength := w.F.Headers().ContainsKey(header.ContentLength)
		autoChunk := false
		if stream, ok := w._stream.(*HttpResponseStream); ok && stream != nil && stream._options != nil {
			autoChunk = stream._options.AutoChunk().Get()
		}

		if isHead {
			w._chunking = false
			w.F.Headers().Del(header.TransferEncoding)
		} else if !hasBody {
			w._chunking = false
			w.F.Headers().Del(header.ContentLength)
			w.F.Headers().Del(header.TransferEncoding)
		} else if hasChunked || (http11 && autoChunk && !hasLength) {
			w._chunking = true
			w.F.Headers().Del(header.ContentLength)
			w.F.Headers().TransferEncoding().Set([]string{chunked})
		} else if !hasLength {
			if http11 {
				w._chunking = true
				w.F.Headers().TransferEncoding().Set([]string{chunked})
			} else {
				w._chunking = false
				w.F.Headers().Connection().Set([]string{"close"})
				if stream := requestStream(w); stream != nil {
					_ = stream.WriteByte(CloseAfterReply)
				}
			}
		}
		if w._chunking {
			w.F.Headers().Del(header.ContentLength)
		}
		if stream, ok := w._stream.(*HttpResponseStream); ok && stream != nil {
			stream._chunking = w._chunking
		}
		return next(w)
	}
}

func WriteStatusLine(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		code := w.F.StatusCode().Get()
		description := status.CodeDescription[code]
		if description == "" {
			description = "Unknown Status"
		}
		if _, err := io.WriteString(w._stream, w.F.RequestFeature().Protocol().Get()); err != nil {
			return err
		}
		if err := w._stream.WriteByte(' '); err != nil {
			return err
		}
		if _, err := w._stream.Write(strconv.AppendInt(w._code[:0], int64(code), 10)); err != nil {
			return err
		}
		if err := w._stream.WriteByte(' '); err != nil {
			return err
		}
		if _, err := io.WriteString(w._stream, description); err != nil {
			return err
		}
		if _, err := w._stream.Write(_CRLF); err != nil {
			return err
		}
		return next(w)
	}
}

var errWireHeader = errors.New("http format wire header error")

func WriteHeader(next ResponseHandler) ResponseHandler {
	return func(w *HttpResponseBodyFeature) error {
		wire, err := w.F.Headers().ToString(map[string]bool{header.Trailer: true})
		if err != nil {
			return errWireHeader
		}
		if _, err := w._stream.Write([]byte(wire)); err != nil {
			return err
		}
		if w._chunking {
			trailers := w.F.Headers().Trailer().Get()
			if trailers != nil {
				names := make([]string, 0)
				for key := range trailers.Store().Get() {
					names = append(names, key)
				}
				if len(names) > 0 {
					trailerHeader := header.Trailer + ": " + strings.Join(names, ", ") + "\r\n"
					if _, err := w._stream.Write([]byte(trailerHeader)); err != nil {
						return err
					}
				}
			}
		}
		if _, err := w._stream.Write(_CRLF); err != nil {
			return err
		}
		return next(w)
	}
}

func requestStream(w *HttpResponseBodyFeature) *HttpRequestStream {
	if w == nil || w.F == nil || w.F.RequestFeature() == nil || w.F.RequestFeature().Stream().Get() == nil {
		return nil
	}
	stream, _ := w.F.RequestFeature().Stream().Get().(*HttpRequestStream)
	return stream
}

type BodyWriter struct {
	_stream IO.Stream
	_res    features.IHttpResponseFeature
}

func (t *BodyWriter) Write(p []byte) (int, error) {
	if t == nil || t._stream == nil {
		return 0, io.ErrClosedPipe
	}
	return t._stream.Write(p)
}

func (t *BodyWriter) Flush() error {
	if t == nil || t._stream == nil {
		return io.ErrClosedPipe
	}
	return t._stream.Flush()
}

func (t *BodyWriter) Close() error {
	if t == nil || t._res == nil || t._res.RequestFeature() == nil {
		return io.ErrClosedPipe
	}
	return t._res.RequestFeature().Stream().Get().WriteByte(CloseAfterReply)
}
