// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"time"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/IO"
	"github.com/go-netcore/core/threading"
)

var (
	_CRLF           = []byte("\r\n")
	errBodyTooLarge = errors.New("the response body size exceeds the set value")
)

type HttpResponseStream struct {
	IO.StreamBase
	S         IO.Stream
	F         features.IHttpResponseFeature
	W         *bufio.Writer
	_options  *server.Options
	_chunking bool
}

func (t *HttpResponseStream) Ctor() {
	t.S = nil
	t.F = nil
	t._options = nil
	t._chunking = false
}

func (t *HttpResponseStream) Ctor_(stream IO.Stream, options *server.Options) {
	t.Ctor()
	t.S = stream
	if t.W != nil {
		t.W.Reset(stream)
	} else {
		t.W = bufio.NewWriterSize(stream, 4<<10)
	}
	t._options = options
}

func (t *HttpResponseStream) Len() core.Property[int64] {
	return core.PropertyFactory(func() int64 {
		if t.W == nil {
			return 0
		}
		return int64(t.W.Buffered())
	}, func(int64) {})
}

func (t *HttpResponseStream) Writeable() bool {
	return t.S != nil && t.S.Writeable()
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

func (t *HttpResponseStream) Write(p []byte) (int, error) {
	if t == nil || t.W == nil {
		return 0, io.ErrClosedPipe
	}
	t.applyWriteTimeout()
	n, err := t.W.Write(p)
	if err != nil {
		t.fail(err)
	}
	return n, err
}

func (t *HttpResponseStream) WriteByte(b byte) error {
	if t == nil || t.W == nil {
		return io.ErrClosedPipe
	}
	t.applyWriteTimeout()
	err := t.W.WriteByte(b)
	if err != nil {
		t.fail(err)
	}
	return err
}

func (t *HttpResponseStream) WriteAsync(p []byte, cancellationToken *threading.CancellationToken) threading.TaskAny[error] {
	return threading.RunTaskAny[error](func(states ...any) error {
		s := states[0].(*HttpResponseStream)
		return s.writePayload(states[1].([]byte))
	}, cancellationToken, t, p)
}

func (t *HttpResponseStream) writePayload(p []byte) error {
	if t == nil || t.W == nil {
		return io.ErrClosedPipe
	}
	if len(p) == 0 {
		return nil
	}
	t.applyWriteTimeout()
	if t._options != nil {
		limit := t._options.MaxResponseBufferSize().Get()
		if !t._chunking && limit > 0 && int64(len(p)) > limit {
			err := errBodyTooLarge
			t.fail(err)
			return err
		}
	}
	var err error
	if t._chunking {
		if _, err = fmt.Fprintf(t.W, "%x\r\n", len(p)); err != nil {
			t.fail(err)
			return err
		}
		t.applyWriteTimeout()
		if _, err = t.W.Write(p); err != nil {
			t.fail(err)
			return err
		}
		t.applyWriteTimeout()
		_, err = t.W.Write(_CRLF)
	} else {
		_, err = t.W.Write(p)
	}
	if err != nil {
		t.fail(err)
	}
	return err
}

func (t *HttpResponseStream) Flush() error {
	if t == nil || t.W == nil {
		return io.ErrClosedPipe
	}
	t.applyWriteTimeout()
	err := t.W.Flush()
	if err != nil {
		t.fail(err)
	}
	return err
}

func (t *HttpResponseStream) Close() error {
	if t == nil || t.W == nil || !t._chunking {
		return nil
	}
	t.applyWriteTimeout()
	if _, err := t.W.Write([]byte("0\r\n")); err != nil {
		t.fail(err)
		return err
	}
	if t.F != nil && t.F.Headers() != nil {
		trailer := t.F.Headers().Trailer().Get()
		if trailer != nil {
			wire, err := trailer.ToString(nil)
			if err != nil {
				return err
			}
			if wire != "" {
				if _, err := t.W.Write([]byte(wire)); err != nil {
					t.fail(err)
					return err
				}
			}
		}
	}
	_, err := t.W.Write(_CRLF)
	if err != nil {
		t.fail(err)
	}
	return err
}

func (t *HttpResponseStream) applyWriteTimeout() {
	if t == nil || t._options == nil || t.S == nil {
		return
	}
	t.WriteTimeout().Set(t._options.ResponseWriteTimeout().Get())
}

// fail 把响应写失败统一转成连接级错误。final 会根据响应是否已经开始决定
// 是否还能写错误响应；已开始的响应只允许关闭连接，不能追加第二个状态行。
func (t *HttpResponseStream) fail(err error) {
	if t == nil || err == nil {
		return
	}
	if t.F == nil || t.F.RequestFeature() == nil || t.F.RequestFeature().Stream().Get() == nil {
		return
	}
	if request, ok := t.F.RequestFeature().Stream().Get().(*HttpRequestStream); ok {
		_ = request.WriteByte(ServerErr)
	}
}
