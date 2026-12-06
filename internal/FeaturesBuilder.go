// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"crypto/tls"
	"errors"
	"fmt"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/lex"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/logging"
)

type handler func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error)

const Version = "banality/0.1.0"

var (
	errExpectNotSupported = errors.New("417|" + "expect not supported")
	errMalformedVersion = errors.New("400|malformed HTTP version")
)

type Cache struct {
	Lif		features.IHttpRequestLifetimeFeature
	Con		features.IHttpConnectionFeature
	Cns		features.IHttpsConnectionFeature
	Req		features.IHttpRequestFeature
	Res		features.IHttpResponseFeature
	Wby		features.IHttpResponseBodyFeature
	Upg		features.IHttpUpgradeFeature
	Hel		features.IHttp2HelloFeature
	Log		features.IHttpLoggingFeature
	Stf		features.IHttpStaticFileFeature
}
type FeaturesBuilder struct {
	frp			sync.Pool
	wsp			sync.Pool
	trp 		sync.Pool
	lfp			sync.Pool
	cfp 		sync.Pool
	rfp 		sync.Pool
	wfp 		sync.Pool
	wbp			sync.Pool																								//response body feature
	ufp 		sync.Pool
	itp			sync.Pool
	hel			sync.Pool
	stf			sync.Pool
	ops			*server.Options
	features	features.IFeatureCollection
	components 	collection.List[core.F11[handler, handler]]
	h          	handler
	logger     	*HttpLoggingFeature
}

func (t *FeaturesBuilder) Ctor() {
	t.frp.New = func() any { return &features.FeatureReferences[Cache]{} }
	t.wsp.New = func() any { return &HttpResponseStream{} }
	t.itp.New = func() any { return &features.ItemFeature{} }
	t.cfp.New = func() any { return &HttpConnectionFeature{} }
	t.lfp.New = func() any { return &HttpRequestLifetimeFeature{} }
	t.rfp.New = func() any { return &HttpRequestFeature{} }
	t.wfp.New = func() any { return &HttpResponseFeature{} }
	t.wbp.New = func() any { return &HttpResponseBodyFeature{} }
	t.ufp.New = func() any { return &HttpUpgradeFeature{} }
	t.hel.New = func() any { return &Http2HelloFeature{} }
}

func (t *FeaturesBuilder) Ctor_(options *server.Options) {
	t.Ctor()
	t.ops = options
}


func (t *FeaturesBuilder) GetFeatureReference() *features.FeatureReferences[Cache] {
	r := &features.FeatureReferences[Cache]{}
	r.CtorCollection(t.features.Clone())
	return r
}

func (t *FeaturesBuilder) Invoke(f *features.FeatureReferences[Cache], r *HttpRequestStream) (fc features.IFeatureCollection, err error) {
	return t.h(f, r)
}

func (t *FeaturesBuilder) protocols(str string) (proto, method, uri string, ok bool) {
	method, rest, ok := strings.Cut(str, " ")
	if !ok {
		return
	}
	uri, proto, ok = strings.Cut(rest, " ")
	return
}

func (t *FeaturesBuilder) Build(f features.IFeatureCollection, logger logging.ILogger, enable bool) {
	t.features = f
	t.components.Add(t.RequestLifetime)																					//配置当前请求的生命周期
	t.components.Add(t.Logger)																							//配置服务器日志
	t.components.Add(t.CreateHttpConnection)																			//创建Connection特征数据对象
	t.components.Add(t.CreateHttpRequest)																				//读取报文状态行与请求头
	t.components.Add(t.CheckProtocol)																					//检查Http协议版本
	t.components.Add(t.Continue100)																						//支持100-continue请求头
	t.components.Add(t.CheckMethod)																						//检查请求方法的合法性
	t.components.Add(t.CheckHost)																						//检查host的合法性
	t.components.Add(t.CheckHeader)																						//检查header的合法性
	t.components.Add(t.CheckTransferEncoding)																			//检查TransferEncoding合法性及编码方式
	t.components.Add(t.BeClose)																							//设置回复后是否关闭连接
	t.components.Add(t.CreateHttpResponse)																				//创建Response特征数据对象
	t.components.Add(t.CreateHttpResponseBody)																			//创建ResponseBody特征数据对象
	t.components.Add(t.CreateHttpUpgrade)																				//创建Upgrade特征数据对象
	t.components.Add(t.NoBody)																							//无请求体http流处理

	t.h = func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		return f.Collection(), nil
	}

	t.components.Reverse().ForEach(func(_ int, k core.F11[handler, handler]) {
		t.h = k(t.h)
	})
	t.logger = &HttpLoggingFeature{logger }
}

func (t *FeaturesBuilder) RequestLifetime(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		features.Fetch(f, &f.Cache.Lif, s, func(state *HttpRequestStream) features.IHttpRequestLifetimeFeature {
			r := t.lfp.Get().(*HttpRequestLifetimeFeature)
			r.Ctor_(state.S._lifetime)
			return r
		})
		return next(f, s)
	}
}
func (t *FeaturesBuilder) Logger(next handler) handler {

	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		if t.ops.EnableLog().Get() {
			features.Fetch(f, &f.Cache.Log, nil, func(any) features.IHttpLoggingFeature {
				return t.logger
			})
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CreateHttpConnection(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		features.Fetch(f, &f.Cache.Con, s.S.C, func(state *HttpConnectionStream) features.IHttpConnectionFeature {
			c := t.cfp.Get().(*HttpConnectionFeature)
			c.Ctor_(state)
			c.RemoteAddress().Set(state.RemoteAddr())
			c.LocalAddress().Set(state.LocalAddr())
			return c
		})
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CreateHttpRequest(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		r := features.Fetch(f, &f.Cache.Req, s, func(state *HttpRequestStream) features.IHttpRequestFeature {
			req := t.rfp.Get().(*HttpRequestFeature)
			req.Ctor_(state, state.MaxRequestBufferSize)
			return req
		})
		if obj := f.Collection().Get(core.TypeOf[*tls.ClientHelloInfo]()); obj != nil {
			hello := obj.(*tls.ClientHelloInfo)
			features.Fetch(f, &f.Cache.Hel, hello, func(state *tls.ClientHelloInfo) features.IHttp2HelloFeature {
				r := t.hel.Get().(*Http2HelloFeature)
				r.Ctor_(state)
				return r
			})
			r.Headers().Set(make(header.DefaultHeader))
			return f.Collection(), nil
		} else {
			var str, proto, method, uri string
			var tr *textproto.Reader
			if obj := t.trp.Get(); obj != nil {
				tr = obj.(*textproto.Reader)
				tr.R = s.R
			} else {
				tr = textproto.NewReader(s.R)
			}
			defer t.trp.Put(tr)
			str, err := tr.ReadLine()
			if err != nil {
				return nil, err
			}
			proto, method, uri, ok := t.protocols(str)
			if !ok || strings.TrimSpace(proto) == "" || strings.TrimSpace(proto) == "" || strings.TrimSpace(uri) == "" {
				return nil, errors.New("invalid HTTP request")
			}
			h := make(header.DefaultHeader)
			mime, err := tr.ReadMIMEHeader()
			if err != nil {
				return nil, err
			}
			if len(mime) > s.MaxHeaderCount {
				return nil, errors.New("431|the number of headers is illegal exceeds the set value")
			}
			h.Store().Set(mime)
			var u *url.URL
			if method == "CONNECT" && !strings.HasPrefix(uri, "/") {
				u, err = url.ParseRequestURI("http://" + uri)
				u.Scheme = ""
			} else {
				u, err = url.ParseRequestURI(uri)
			}
			if err != nil {
				return nil, err
			}
			r.Timestamp().Set(s.S.C._tm)
			r.Url().Set(u)
			r.Method().Set(methods.HttpMethod(method))
			r.Protocol().Set(proto)
			r.Headers().Set(h)
			s.ReadTimeout().Set(0)
			if f.Cache.Log != nil {
				f.Cache.Log.Request(r)
			}
			s.S._lifetime.Token().Register(func(states []any) {
				ff := states[0].(features.IHttpRequestFeature)
				interval := time.Now().Sub(ff.Timestamp().Get()).Milliseconds()
				t.logger.Log(logging.WARNING, __res, ff.Protocol().Get(), r.Method().Get(), r.Host().Get(), r.Url().Get().Path, 418, "text/plain", interval)
				states[1].(*HttpConnectionStream).ReadTimeout().Set(-1)
			}, r, s.S.C)
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckProtocol(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		proto := f.Cache.Req.Protocol().Get()
		var major, minor int
		switch {
		case proto == "HTTP/1.1":
			major = 1
			minor = 1
			break
		case proto == "HTTP/1.0":
			major = 1
			minor = 0
			break
		case !strings.HasPrefix(proto, "HTTP/") || len(proto) != len("HTTP/M.m") || proto[6] != '.':
			return nil, errMalformedVersion
			break
		default:
			if mj, e := strconv.ParseUint(proto[5:6], 10, 0); e == nil {
				major = int(mj)
			} else {
				return nil, e
			}
			if mn, e := strconv.ParseUint(proto[7:8], 10, 0); e == nil {
				minor = int(mn)
			} else {
				return nil, e
			}
		}

		f.Cache.Req.ProtoMajor().Set(major)
		f.Cache.Req.ProtoMinor().Set(minor)
		return next(f, s)
	}
}

const continueToken = "100-continue"
// Continue100 对Expect 100 Continue的支持
func (t *FeaturesBuilder) Continue100(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		c := f.Cache.Req.Headers().Get().Get(header.Expect)
		p := f.Cache.Req.ProtoMajor().Get() >= 1 && f.Cache.Req.ProtoMinor().Get() >= 1
		if p && c != "" && (len(c) != len(continueToken) || !lex.IsToken(c) || c != continueToken) {
			return nil, errExpectNotSupported
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckMethod(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		req := f.Cache.Req
		//h := req.Headers().Get()
		if req.Method().Get() == "PRI" && req.Url().Get().Path == "*" {
			//h.Del(header.ContentLength)
			//h.Set(header.ContentLength, strconv.FormatInt( -1, 10))
			return nil, errors.New("")
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckHost(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		host := f.Cache.Req.Headers().Get().Host().Get()
		if len(host) > 0 && !lex.IsHostToken(host[0]) {
			return nil, errors.New("400|")
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckHeader(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		h := f.Cache.Req.Headers().Get()
		if len(h.Host().Get()) > 1 {
			return nil, errors.New("400|Too many Host in header")
		}
		if hp := h.Get(header.Pragma); hp == "no-cache" {
			if !h.ContainsKey(header.CacheControl) {
				h.Set(header.CacheControl, "no-cache")
			}
		}
		return next(f, s)
	}
}

const chunked = "chunked"
func (t *FeaturesBuilder) CheckTransferEncoding(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		h := f.Cache.Req.Headers().Get()
		TE, hasTE := h.Store().Get()[header.TransferEncoding]
		isChunked := false
		if hasTE {
			if len(TE) > 1 {
				return nil, errors.New(fmt.Sprintf("%d|Too many transfer encodings: %q", 501, TE))
			}
			h.Del(header.TransferEncoding)
			if TE[0] != "" && len(TE[0]) == len(chunked) {
				for i := 0; i < len(TE[0]); i++ {
					a := TE[0][i]
					token := a - 'a' + 'A'
					isChunked = 'A' <= token && token <= 'Z' && token == chunked[i] - 'a' + 'A'
				}
			}
			if isChunked {
				h.Del(header.ContentLength)
				h.Set(header.ContentLength, strconv.FormatInt(-1, 10))
				h.TransferEncoding().Set([]string{chunked})
			} else {
				return nil, errors.New(fmt.Sprintf("%d|unsupported transfer encoding: %q", 501, TE[0]))
			}
		}
		f.Cache.Req.Chunked().Set(isChunked)
		return next(f, s)
	}
}

func (t *FeaturesBuilder) BeClose(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		major := f.Cache.Req.ProtoMajor().Get()
		minor := f.Cache.Req.ProtoMinor().Get()
		if s.Close() != nil {
			goto RETURN
		}
		if con := f.Cache.Req.Headers().Get().Connection().Get(); len(con) == 0 {
			_ = s.WriteByte(0x1)
			goto RETURN
		}
		if major < 1 {
			_ = s.WriteByte(0x1)
			goto RETURN
		}
		for _, v := range f.Cache.Req.Headers().Get().Connection().Get() {
			if strings.TrimSpace(v) == "close" {
				_ = s.WriteByte(0x1)
				goto RETURN
			}
		}
		if major ==1 && minor == 0 {
			for _, v := range f.Cache.Req.Headers().Get().Connection().Get() {
				if strings.TrimSpace(v) != "keep-alive" {
					_ = s.WriteByte(0x1)
					goto RETURN
				}
			}
		}
	RETURN:
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CreateHttpResponse(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		features.Fetch(f, &f.Cache.Res, f.Cache, func(state Cache) features.IHttpResponseFeature {
			w := t.wsp.Get().(*HttpResponseStream)
			w.Ctor_(state.Con.Stream(), t.ops)
			r := t.wfp.Get().(*HttpResponseFeature)
			r.Ctor_(state.Req, w)
			w.F = r
			r.Headers().Server().Set([]string { Version })
			return r
		})
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CreateHttpResponseBody(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		features.Fetch(f, &f.Cache.Wby, f.Cache, func(state Cache) features.IHttpResponseBodyFeature {
			r := t.wbp.Get().(*HttpResponseBodyFeature)
			r.Ctor_(state.Res, state.Log)
			return r
		})
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CreateHttpUpgrade(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		features.Fetch(f, &f.Cache.Upg, s, func(state *HttpRequestStream) features.IHttpUpgradeFeature {
			r := t.ufp.Get().(*HttpUpgradeFeature)
			r.Ctor_(f.Cache.Req, state)
			return r
		})
		return next(f, s)
	}
}

func (t *FeaturesBuilder) NoBody(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		if !f.Cache.Req.Body().Get().Readable() {
			s.ReadSectionAsync(nil, 0, 1, nil)
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) Release(f *features.FeatureReferences[Cache]) {
	if v, ok := f.Cache.Lif.(*HttpRequestLifetimeFeature); ok {
		t.lfp.Put(v)
	}
	if v, ok := f.Cache.Req.(*HttpRequestFeature); ok {
		t.rfp.Put(v)
	}
	if v, ok := f.Cache.Con.(*HttpConnectionFeature); ok {
		t.cfp.Put(v)
	}
	if f.Cache.Hel != nil {
		if v, ok := f.Cache.Hel.(*Http2HelloFeature); ok {
			t.hel.Put(v)
		}
	}
	if v, ok := f.Cache.Res.(*HttpResponseFeature); ok {
		s := v.Body().Get()
		if r, ok := s.(*HttpResponseStream); ok {
			t.wsp.Put(r)
		}
		v._body = nil
		t.wfp.Put(v)
	}
	if v, ok := f.Cache.Wby.(*HttpResponseBodyFeature); ok {
		t.wbp.Put(v)
	}
	if v, ok := f.Cache.Upg.(*HttpUpgradeFeature); ok {
		t.ufp.Put(v)
	}
	t.frp.Put(f)
}
