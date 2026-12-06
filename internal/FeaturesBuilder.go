// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/lex"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/http2"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
	"io"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

type handler func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error)

const Version = "banality/0.1.0"

var (
	errExpectNotSupported = errors.New("417|" + "expect not supported")
	errMalformedVersion   = errors.New("400|malformed HTTP version")
)

type Cache struct {
	Tls features.IHttp2ConnectionFeature
	Lif features.IHttpRequestLifetimeFeature
	Con features.IHttpConnectionFeature
	Cns features.IHttpsConnectionFeature
	Req features.IHttpRequestFeature
	Res features.IHttpResponseFeature
	Wby features.IHttpResponseBodyFeature
	Upg features.IHttpUpgradeFeature
	Log features.IHttpLoggingFeature
	Stf features.IHttpStaticFileFeature
}
type FeaturesBuilder struct {
	frp        sync.Pool
	wsp        sync.Pool
	trp        sync.Pool
	lfp        sync.Pool
	tls        sync.Pool
	cfp        sync.Pool
	rfp        sync.Pool
	wfp        sync.Pool
	wbp        sync.Pool //response body feature
	ufp        sync.Pool
	itp        sync.Pool
	stf        sync.Pool
	ops        *server.Options
	features   features.IFeatureCollection
	components collection.List[core.F11[handler, handler]]
	h          handler
	logger     *HttpLoggingFeature
	_buildMu   sync.Mutex
	_built     bool
	_featureMu sync.RWMutex
}

func (t *FeaturesBuilder) Ctor() {
	t.frp.New = func() any { return &features.FeatureReferences[Cache]{} }
	t.wsp.New = func() any { return &HttpResponseStream{} }
	t.itp.New = func() any { return &features.ItemFeature{} }
	t.tls.New = func() any { return &Http2ConnectionFeature{} }
	t.cfp.New = func() any { return &HttpConnectionFeature{} }
	t.lfp.New = func() any { return &HttpRequestLifetimeFeature{} }
	t.rfp.New = func() any { return &HttpRequestFeature{} }
	t.wfp.New = func() any { return &HttpResponseFeature{} }
	t.wbp.New = func() any { return &HttpResponseBodyFeature{} }
	t.ufp.New = func() any { return &HttpUpgradeFeature{} }
}

func (t *FeaturesBuilder) Ctor_(options *server.Options) {
	t.Ctor()
	t.ops = options
}

func (t *FeaturesBuilder) GetFeatureReference() *features.FeatureReferences[Cache] {
	r := t.frp.Get().(*features.FeatureReferences[Cache])
	t._featureMu.RLock()
	r.CtorCollection(t.features.Clone())
	t._featureMu.RUnlock()
	return r
}

func (t *FeaturesBuilder) SetFeature(key core.Type, value any) {
	if t == nil || t.features == nil {
		return
	}
	t._featureMu.Lock()
	t.features.Set(key, value)
	t._featureMu.Unlock()
}

func (t *FeaturesBuilder) Invoke(f *features.FeatureReferences[Cache], r *HttpRequestStream) (fc features.IFeatureCollection, err error) {
	if t == nil || t.h == nil || f == nil || r == nil {
		return nil, errors.New("http feature builder is not initialized")
	}
	return t.h(f, r)
}

func (t *FeaturesBuilder) protocols(str string) (proto, method, uri string, ok bool) {
	if strings.Count(str, " ") != 2 {
		return "", "", "", false
	}
	method, rest, ok := strings.Cut(str, " ")
	if !ok {
		return
	}
	uri, proto, ok = strings.Cut(rest, " ")
	if !ok || !lex.IsToken(method) || uri == "" || proto == "" {
		return "", "", "", false
	}
	return
}

func (t *FeaturesBuilder) Build(f features.IFeatureCollection, logger logging.ILogger, enable bool) {
	if t == nil || f == nil {
		return
	}
	t._buildMu.Lock()
	defer t._buildMu.Unlock()
	if t._built {
		t.features = f
		return
	}
	_ = enable
	t.features = f
	t.components = collection.List[core.F11[handler, handler]]{}
	t.components.Add(t.RequestLifetime)        //配置当前请求的生命周期
	t.components.Add(t.Logger)                 //配置服务器日志
	t.components.Add(t.CreateHttp2Connection)  //有条件创建http2特征对象
	t.components.Add(t.CreateHttpConnection)   //创建Connection特征数据对象
	t.components.Add(t.CreateHttpRequest)      //读取报文状态行与请求头
	t.components.Add(t.CheckProtocol)          //检查Http协议版本
	t.components.Add(t.Continue100)            //支持100-continue请求头
	t.components.Add(t.CheckMethod)            //检查请求方法的合法性
	t.components.Add(t.CheckHost)              //检查host的合法性
	t.components.Add(t.CheckHeader)            //检查header的合法性
	t.components.Add(t.CheckTransferEncoding)  //检查TransferEncoding合法性及编码方式
	t.components.Add(t.CheckBodyLength)        //在业务执行前拒绝超限的Content-Length
	t.components.Add(t.BeClose)                //设置回复后是否关闭连接
	t.components.Add(t.CreateHttpResponse)     //创建Response特征数据对象
	t.components.Add(t.CreateHttpResponseBody) //创建ResponseBody特征数据对象
	t.components.Add(t.CreateHttpUpgrade)      //创建Upgrade特征数据对象
	t.components.Add(t.NoBody)                 //无请求体http流处理

	t.h = func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		return f.Collection(), nil
	}

	t.components.Reverse().ForEach(func(_ int, k core.F11[handler, handler]) {
		t.h = k(t.h)
	})
	t.logger = &HttpLoggingFeature{}
	t.logger.Ctor_(logger)
	t._built = true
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
func (t *FeaturesBuilder) CreateHttp2Connection(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		// TLS ALPN 必须在 HTTP/1 解析前完成握手，并由 http2 中间件接管连接。
		if conn, ok := s.S.C.C.(*tls.Conn); ok {
			s.ReadTimeout().Set(t.ops.RequestHeadersTimeout().Get())
			if err := conn.Handshake(); err != nil {
				return nil, err
			}
			// 握手消耗的时间不能计入请求头读取期限，握手完成后重新起算。
			s.ReadTimeout().Set(t.ops.RequestHeadersTimeout().Get())
			if conn.ConnectionState().NegotiatedProtocol != "h2" {
				// 只有 ALPN 明确选择 h2 才截断 HTTP/1 Feature 链。http/1.1、
				// 空协议以及未知协议都必须继续进入 HTTP/1 解析器。
				return next(f, s)
			}
			features.Fetch(f, &f.Cache.Tls, conn, func(state *tls.Conn) features.IHttp2ConnectionFeature {
				c := t.tls.Get().(*Http2ConnectionFeature)
				stream := &HttpConnectionStream{}
				stream.Ctor_(state)
				c.Ctor_(stream, state.ConnectionState().NegotiatedProtocol)
				return c
			})
			return f.Collection(), nil
		}

		// h2c prior knowledge 没有 HTTP/1 请求行，必须在 CreateHttpRequest 之前
		// 识别固定的客户端前言并脱离 HTTP/1 读取器。
		if !isHttp2PriorKnowledge(s) {
			return next(f, s)
		}
		prefix, connection, err := s.DetachForUpgrade()
		if err != nil {
			return nil, err
		}
		stream := &HttpUpgradeStream{}
		stream.Ctor_(prefix, connection)
		features.Fetch(f, &f.Cache.Tls, stream, func(state *HttpUpgradeStream) features.IHttp2ConnectionFeature {
			c := t.tls.Get().(*Http2ConnectionFeature)
			c.Ctor_(state, "h2c")
			return c
		})
		return f.Collection(), nil
	}
}

// isHttp2PriorKnowledge 在不消费字节的前提下判断连接是否以 HTTP/2 客户端前言
// 开始。首字节预筛选避免普通 HTTP/1 请求进行额外的 24 字节等待。
func isHttp2PriorKnowledge(stream *HttpRequestStream) bool {
	if stream == nil || stream.R == nil || stream.R.Size() < len(http2.ClientPreface) {
		return false
	}
	first, err := stream.Peek(1)
	if err != nil || first[0] != http2.ClientPreface[0] {
		return false
	}
	prefix, err := stream.Peek(len(http2.ClientPreface))
	if err != nil {
		return false
	}
	return http2.IsClientPreface(prefix)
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
		maxBody := int64(0)
		if t.ops != nil {
			maxBody = t.ops.MaxRequestBodySize().Get()
		}
		r := features.Fetch(f, &f.Cache.Req, s, func(state *HttpRequestStream) features.IHttpRequestFeature {
			req := t.rfp.Get().(*HttpRequestFeature)
			req.Ctor_(state, maxBody)
			return req
		})
		lineBudget := s.MaxRequestBufferSize
		if lineBudget <= 0 && t.ops != nil {
			lineBudget = t.ops.MaxRequestBufferSize().Get()
		}
		requestLine, err := readStrictLine(s.R, lineBudget)
		if err != nil {
			return nil, err
		}
		headerBytes := int64(len(requestLine) + 2)
		proto, method, uri, ok := t.protocols(string(requestLine))
		if !ok {
			return nil, errors.New("400|invalid HTTP request line")
		}
		h := header.NewDefaultHeader()
		mime, consumed, err := readStrictMIMEHeader(s.R, lineBudget-headerBytes, s.MaxHeaderCount)
		if err != nil {
			return nil, err
		}
		_ = consumed
		h.Store().Set(mime)
		var u *url.URL
		if method == "CONNECT" && !strings.HasPrefix(uri, "/") {
			u, err = url.ParseRequestURI("http://" + uri)
			if err == nil {
				u.Scheme = ""
			}
		} else {
			u, err = url.ParseRequestURI(uri)
		}
		if err != nil {
			return nil, errors.New("400|invalid request target")
		}
		r.Timestamp().Set(s.S.C.Timestamp().Get())
		r.Url().Set(u)
		r.Method().Set(methods.HttpMethod(method))
		r.Protocol().Set(proto)
		r.Headers().Set(h)
		if hosts := h.Host().Get(); len(hosts) > 0 {
			r.Host().Set(hosts[0])
		}
		if f.Collection().Get(core.TypeOf[features.IHttpsConnectionFeature]()) != nil {
			r.Scheme().Set("https")
		} else {
			r.Scheme().Set("http")
		}
		// HEADERS 已经完整解析，从这里开始只限制请求头；请求体使用
		// MaxRequestBodySize 的独立上限，不再消耗连接或请求头预算。
		s.EndRequestHeaders()
		s.ReadTimeout().Set(0)
		if f.Cache.Log != nil {
			f.Cache.Log.Request(r)
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckProtocol(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		proto := f.Cache.Req.Protocol().Get()
		if len(proto) != len("HTTP/M.m") || !strings.HasPrefix(proto, "HTTP/") || proto[6] != '.' {
			return nil, errMalformedVersion
		}
		if proto[5] < '0' || proto[5] > '9' || proto[7] < '0' || proto[7] > '9' {
			return nil, errMalformedVersion
		}
		major := int(proto[5] - '0')
		minor := int(proto[7] - '0')
		if major != 1 || (minor != 0 && minor != 1) {
			return nil, errMalformedVersion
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
		values := f.Cache.Req.Headers().Get().Store().Get()[header.Expect]
		http11 := f.Cache.Req.ProtoMajor().Get() == 1 && f.Cache.Req.ProtoMinor().Get() >= 1
		if len(values) > 0 {
			if !http11 || len(values) != 1 || !strings.EqualFold(trimOWS(values[0]), continueToken) {
				return nil, errExpectNotSupported
			}
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckMethod(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		req := f.Cache.Req
		if req.Method().Get() == "PRI" && req.Url().Get().Path == "*" {
			return nil, errors.New("400|invalid method")
		}
		if !lex.IsToken(string(req.Method().Get())) {
			return nil, errors.New("400|invalid method")
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckHost(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		hosts := f.Cache.Req.Headers().Get().Host().Get()
		major := f.Cache.Req.ProtoMajor().Get()
		minor := f.Cache.Req.ProtoMinor().Get()
		if major == 1 && minor >= 1 && len(hosts) == 0 {
			return nil, errors.New("400|Host header is required")
		}
		for _, host := range hosts {
			host = strings.TrimSpace(host)
			if major == 1 && minor >= 1 && host == "" {
				return nil, errors.New("400|Host header is empty")
			}
			if host != "" && (!lex.IsHostToken(host) || strings.ContainsAny(host, ", ")) {
				return nil, errors.New("400|invalid Host header")
			}
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) CheckHeader(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		h := f.Cache.Req.Headers().Get()
		store := h.Store().Get()
		count := 0
		for _, values := range store {
			count += len(values)
		}
		if count > s.MaxHeaderCount {
			return nil, errors.New("431|the number of headers is illegal exceeds the set value")
		}
		if len(h.Host().Get()) > 1 {
			return nil, errors.New("400|Too many Host in header")
		}
		if values := store[header.ContentLength]; len(values) > 1 {
			first := trimOWS(values[0])
			for _, value := range values[1:] {
				if trimOWS(value) != first {
					return nil, errors.New("400|conflicting Content-Length headers")
				}
			}
		}
		if values, ok := store[header.ContentLength]; ok {
			for _, value := range values {
				length, err := parseContentLength(value)
				if err != nil || length < 0 {
					return nil, errors.New("400|invalid Content-Length header")
				}
			}
		}
		if hp := h.Get(header.Pragma); hp == "no-cache" {
			if !h.ContainsKey(header.CacheControl) {
				h.Set(header.CacheControl, "no-cache")
			}
		}
		return next(f, s)
	}
}

// CheckBodyLength 在业务执行前拒绝声明的超大 Content-Length，避免业务已经返回
// 成功响应后，final 阶段才发现请求体超限。
func (t *FeaturesBuilder) CheckBodyLength(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		if t.ops == nil || f.Cache.Req == nil || f.Cache.Req.Chunked().Get() {
			return next(f, s)
		}
		length := f.Cache.Req.Headers().Get().ContentLength()
		if length > t.ops.MaxRequestBodySize().Get() {
			return nil, errors.New("413|request body too large")
		}
		return next(f, s)
	}
}

// readStrictLine 读取一条以 CRLF 结尾且不超过预算的协议行。裸 LF、超长行和
// 半截行都会被拒绝，避免不同 HTTP 实现之间的解释差异。
func readStrictLine(reader *bufio.Reader, limit int64) ([]byte, error) {
	if reader == nil {
		return nil, errClosedConnection
	}
	if limit <= 0 {
		return nil, errors.New("431|request headers exceed the configured limit")
	}
	line := make([]byte, 0, 128)
	for {
		part, err := reader.ReadSlice('\n')
		if int64(len(line)+len(part)) > limit {
			return nil, errors.New("431|request headers exceed the configured limit")
		}
		line = append(line, part...)
		switch err {
		case nil:
			if len(line) < 2 || line[len(line)-2] != '\r' {
				return nil, errors.New("400|malformed line ending")
			}
			return line[:len(line)-2], nil
		case bufio.ErrBufferFull:
			continue
		case io.EOF:
			if len(line) == 0 {
				return nil, io.EOF
			}
			return nil, io.ErrUnexpectedEOF
		default:
			return nil, err
		}
	}
}

// readStrictMIMEHeader 严格解析请求头：拒绝 obs-fold、非法字段名、非法字段值
// 和超过配置数量的字段。返回值包含请求头独占的字节数。
func readStrictMIMEHeader(reader *bufio.Reader, limit int64, maxFields int) (map[string][]string, int64, error) {
	if maxFields <= 0 {
		maxFields = 100
	}
	result := make(map[string][]string)
	total := int64(0)
	fields := 0
	for {
		line, err := readStrictLine(reader, limit-total)
		if err != nil {
			return nil, total, err
		}
		total += int64(len(line) + 2)
		if len(line) == 0 {
			return result, total, nil
		}
		if line[0] == ' ' || line[0] == '\t' {
			return nil, total, errors.New("400|obsolete header line folding is not supported")
		}
		index := bytes.IndexByte(line, ':')
		if index <= 0 {
			return nil, total, errors.New("400|malformed header field")
		}
		name := string(line[:index])
		if !lex.IsToken(name) {
			return nil, total, errors.New("400|invalid header field name")
		}
		value := trimOWS(string(line[index+1:]))
		if !validHeaderFieldValue(value) {
			return nil, total, errors.New("400|invalid header field value")
		}
		key := textproto.CanonicalMIMEHeaderKey(name)
		result[key] = append(result[key], value)
		fields++
		if fields > maxFields {
			return nil, total, errors.New("431|the number of headers is illegal exceeds the set value")
		}
	}
}

func trimOWS(value string) string {
	return strings.Trim(value, " \t")
}

func validHeaderFieldValue(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == '\t' {
			continue
		}
		if c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

// parseContentLength 只接受 ASCII 十进制数字。正负号、空值、内部空白和逗号
// 分隔形式都不属于本服务器支持的 Content-Length 语法。
func parseContentLength(value string) (int64, error) {
	value = trimOWS(value)
	if value == "" {
		return 0, errors.New("empty Content-Length")
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return 0, errors.New("non-digit Content-Length")
		}
	}
	return strconv.ParseInt(value, 10, 64)
}

const chunked = "chunked"

func (t *FeaturesBuilder) CheckTransferEncoding(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		h := f.Cache.Req.Headers().Get()
		TE, hasTE := h.Store().Get()[header.TransferEncoding]
		isChunked := false
		if hasTE {
			if h.ContainsKey(header.ContentLength) {
				return nil, errors.New("400|both Transfer-Encoding and Content-Length are present")
			}
			h.Del(header.TransferEncoding)
			tokens := splitHeaderTokens(TE)
			if len(tokens) != 1 || !strings.EqualFold(tokens[0], chunked) || !lex.IsToken(tokens[0]) {
				return nil, fmt.Errorf("%d|unsupported transfer encoding: %q", 501, strings.Join(tokens, ", "))
			}
			isChunked = true
			h.Del(header.ContentLength)
			h.Set(header.ContentLength, strconv.FormatInt(-1, 10))
			h.TransferEncoding().Set([]string{chunked})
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
			return next(f, s)
		}
		tokens := splitHeaderTokens(f.Cache.Req.Headers().Get().Connection().Get())
		closeConnection := major < 1
		if major == 1 && minor == 0 {
			closeConnection = !containsToken(tokens, "keep-alive")
		} else if major > 1 || (major == 1 && minor >= 1) {
			closeConnection = containsToken(tokens, "close")
		}
		if closeConnection {
			_ = s.WriteByte(CloseAfterReply)
		}
		return next(f, s)
	}
}

func splitHeaderTokens(values []string) []string {
	tokens := make([]string, 0)
	for _, value := range values {
		for _, token := range strings.Split(value, ",") {
			token = strings.TrimSpace(token)
			if token != "" {
				tokens = append(tokens, token)
			}
		}
	}
	return tokens
}

func containsToken(values []string, target string) bool {
	for _, value := range values {
		if strings.EqualFold(value, target) {
			return true
		}
	}
	return false
}

func (t *FeaturesBuilder) CreateHttpResponse(next handler) handler {
	return func(f *features.FeatureReferences[Cache], s *HttpRequestStream) (features.IFeatureCollection, error) {
		features.Fetch(f, &f.Cache.Res, f.Cache, func(state Cache) features.IHttpResponseFeature {
			w := t.wsp.Get().(*HttpResponseStream)
			w.Ctor_(state.Con.Stream(), t.ops)
			r := t.wfp.Get().(*HttpResponseFeature)
			r.Ctor_(state.Req, w)
			w.F = r
			r.Headers().Server().Set([]string{Version})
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
			// 无请求体时预读下一个字节：既能提前发现 keep-alive 后续请求，也能
			// 在业务处理期间检测客户端断开并取消 RequestAborted。
			task := s.PeekAsync(1, nil)
			if task != nil && s.S != nil {
				generation := s.S.LifetimeGeneration()
				task.Finally(func(states ...any) {
					withError, ok := states[0].(threading.TaskAnyWithError[error])
					if !ok {
						return
					}
					err := withError.Error()
					if err == nil {
						return
					}
					if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
						return
					}
					s.S.CancelLifetimeAt(generation)
				}, task)
			}
		}
		return next(f, s)
	}
}

func (t *FeaturesBuilder) Release(f *features.FeatureReferences[Cache]) {
	if t == nil || f == nil {
		return
	}
	if v, ok := f.Cache.Lif.(*HttpRequestLifetimeFeature); ok {
		t.lfp.Put(v)
	}
	if v, ok := f.Cache.Req.(*HttpRequestFeature); ok {
		t.rfp.Put(v)
	}
	if v, ok := f.Cache.Con.(*HttpConnectionFeature); ok {
		t.cfp.Put(v)
	}
	if v, ok := f.Cache.Res.(*HttpResponseFeature); ok {
		if r, ok := v.Body().Get().(*HttpResponseStream); ok && r != nil {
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
	*f = features.FeatureReferences[Cache]{}
	t.frp.Put(f)
}
