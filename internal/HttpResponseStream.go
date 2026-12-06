// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"errors"
	"fmt"
	"time"
	"unsafe"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

var (
	_CRLF  = []byte("\r\n")
	errBodyTooLarge = errors.New("the response body size exceeds the set value")
)

type HttpResponseStream struct {
	IO.StreamBase
	S			IO.Stream
	F			features.IHttpResponseFeature
	W			*bufio.Writer
	_options	*server.Options
	_chunking	bool
}

func (t *HttpResponseStream) Ctor() {
}
func (t *HttpResponseStream) Ctor_(stream IO.Stream, options *server.Options) {
	t.Ctor()
	t.S = stream
	if t.W != nil {
		t.W.Reset(stream)
	} else {
		t.W = bufio.NewWriterSize(stream, 4 << 10)
	}
	t._options = options
}
func (t *HttpResponseStream) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		l := t.W.Buffered()
		return *(*int64)(unsafe.Pointer(&l))
	}, func(i int64) {})
}
func (t *HttpResponseStream) Writeable() bool {
	return t.S.Writeable()
}
func (t *HttpResponseStream) Seekable() bool {
	return false
}
func (t *HttpResponseStream) Readable() bool {
	return false
}
func (t *HttpResponseStream) CanTimeout() bool {
	return false
}
func (t *HttpResponseStream) ReadTimeout() core.Property[time.Duration] {
	return t.S.ReadTimeout()
}
func (t *HttpResponseStream) WriteTimeout() core.Property[time.Duration] {
	return t.S.WriteTimeout()
}
func (t *HttpResponseStream) Write(p []byte) (n int, err error) {
	return t.W.Write(p)
}
func (t *HttpResponseStream) WriteByte(b byte) error {
	return t.W.WriteByte(b)
}
func (t *HttpResponseStream) WriteAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskF21(func(s *HttpResponseStream, a []byte) error {
		size := int64(len(p))
		auto := s._options.AutoChunk().Get()
		chunking := s.F.Headers().ContainsValue(header.TransferEncoding, chunked)
		s._chunking = auto || chunking
		var err error
		limit := s._options.MaxResponseBufferSize().Get()
		switch {
		case auto && !chunking:																							//服务器是否配置为自动chunk编码
			_, err = fmt.Fprintf(s.W, "%s: %s%s", header.TransferEncoding, chunked, _CRLF) //添加TE标头
			s.W.Write(_CRLF)                                                               //写入标头部分结束标志
			for err == nil {
				if size > limit {
					_, err = fmt.Fprintf(s.W, "%x\r\n", limit)
					s.W.Write(a[:limit])
					s.W.Write(_CRLF)
					a = a[limit:]
					size = int64(len(a))
					continue
				}
				break
			}
			_, err = fmt.Fprintf(s.W, "%x\r\n", len(a))
			s.W.Write(a)
			s.W.Write(_CRLF)
			return err
		case !chunking && size > limit:																					//是否配置为非chunk编码模式并且数据大小大于阈值
			return errBodyTooLarge //response body过大，大于服务器设定大小
		case !s._chunking && !s.F.Headers().ContainsKey(header.ContentLength):											//是否配置为非chunk编码模式并且用户未设置Content-Length标头
			_, err = fmt.Fprintf(s.W, "%s: %d%s", header.ContentLength, size, _CRLFx2) //自动计算Content-Length值
			s.W.Write(a)
		default:
			s.W.Write(_CRLF) //写入标头部分结束标志
			s.W.Write(a)
		}
		return err
	}, cancellationToken, t, p)
}
func (t *HttpResponseStream) Flush() error {
	return t.W.Flush()
}

func (t *HttpResponseStream) Close() error {
	var err error
	if t._chunking {
		_, err = t.W.Write([]byte("0\r\n"))
		var trailer string
		trailer, err = t.F.Headers().Trailer().Get().ToString(nil)
		if err == nil {
			_, err = t.W.Write(*(*[]byte)(unsafe.Pointer(&trailer)))
		}
		_, err = t.W.Write(_CRLF)
	}
	return err
}
