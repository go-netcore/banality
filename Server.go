// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package banality

//***************************************************************************
//* Default HTTP server 'Banality' implementation.
//*
//* Create by 18lii 2025-4-22
//*
//* Version: 0.1.0
//*
//* Description:
//* 1. A simple HTTP server implemented, supporting HTTP1.0, HTTP1.1,
//*    and corresponding TLS security policies.
//* 2. The various characteristic values of the server can be customized
//*    by configuring the relevant parameters of ServerOptions through
//*    method WebHostBuilder.ConfigureBanality(...).
//***************************************************************************

import (
	"crypto/tls"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"time"
)
import (
	"github.com/go-netcore/abs/http"
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/banality/internal"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
)

const version = internal.Version

// Server is the default implementation of the HTTP server for the
// IServer interface, fully adapted to the IoC mode and Pseudo-Task
// system. The server uses a lot of object pools(sync.Pool) to reduce
// performance overhead and uses the local task pool(threading.ThreadQueueLocal)
// to control throughput; The behavior of the server can be adjusted
// by configuring server.Options.
//
// This server is automatically used by the framework.
type Server struct {
	_f		features.IFeatureCollection
	_o		*server.Options
	_c		*threading.CancellationTokenSource
	_b		*internal.FeaturesBuilder
	_log	logging.ILogger
	_cmu	sync.Mutex
	_hcp	sync.Pool
	_hsp	sync.Pool
	_rsp	sync.Pool
}

func (t *Server) Ctor() {
	t._f = core.New[*features.FeatureCollection]()
	features.Set[server.IServerAddressesFeature](core.New[*internal.ServerAddressesFeature](), t._f)
	features.Set[server.IServerCertificateFeature](&internal.ServerCertificateFeature{}, t._f)
	t._o = core.New[*server.Options]()
	t._b = core.New[*internal.FeaturesBuilder](t._o)
	t._log = core.New[*logging.Logger]()
	t._hcp = sync.Pool{ New: func() any { return &internal.HttpConnectionStream{} } }
	t._hsp = sync.Pool{ New: func() any { return &internal.HttpStreamReader{} } }
	t._rsp = sync.Pool{ New: func() any { return &internal.HttpRequestStream{} } }
}

func (t *Server) Ctor_(builder *internal.FeaturesBuilder, options *server.Options, logger logging.ILogger) {
	t.Ctor()
	t._b = builder
	t._o = options
	t._log = logger
}

func (t *Server) Features() features.IFeatureCollection {
	return t._f
}

func (t *Server) StartAsync(app http.IHttpApplication, cancellationToken *threading.CancellationToken) threading.Task {
	if cancellationToken == nil {
		t._c = core.New[*threading.CancellationTokenSource]()
	}
	cancellationToken = t._c.Token()
	addr := features.Get[server.IServerAddressesFeature](t._f)
	t._b.Build(t._f, t._log, t._o.EnableLog().Get())
	tasks := make([]threading.Task, 0)
	addrs := make([]string, 0)
	addr.Addresses().ForEach(func(_ int, item server.AddressString) {
		if strings.HasPrefix(item.ToString(), "https://") {
			tasks = append(tasks, t.http2(app, strings.TrimPrefix(item.ToString(), "https://"), threading.CreateLinkedTokenSource(cancellationToken).Token()))
		} else {
			tasks = append(tasks, t.http1(app, strings.TrimPrefix(item.ToString(), "http://"), threading.CreateLinkedTokenSource(cancellationToken).Token()))
		}
		addrs = append(addrs, string(item))
	})
	__logf("%c[1;40;32m%s%c[0m %s", 0x1b, "now listening on:", 0x1b, strings.Join(addrs, "; "))
	return threading.WhenAllTask(tasks...)
}

func (t *Server) StopAsync(cancellationToken *threading.CancellationToken) threading.Task {
	return threading.RunTask(func(states ...any) {
		t._c.Cancel()
	}, cancellationToken)
}

func (t *Server) http1(app http.IHttpApplication, addr string, cancellationToken *threading.CancellationToken) threading.Task {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		threading.CreateLinkedTokenSource(cancellationToken).Cancel()
		panic("listen tcp error:" + err.Error())
	}
	return t.listen(l, app, cancellationToken)
}

func (t *Server) http2(app http.IHttpApplication, addr string, cancellationToken *threading.CancellationToken) threading.Task {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		panic("listen tcp error:" + err.Error())
	}
	if cert := features.Get[server.IServerCertificateFeature](t.Features()); cert != nil {
		config, err := cert.GetTlsConfig(func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			t._f.Set(core.TypeOf[*tls.ClientHelloInfo](), info)
			return nil, nil
		})
		hsc := &internal.HttpsConnectionFeature{}
		hsc.ClientCertificates().Set(config.Certificates)

		t._f.Set(core.TypeOf[features.IHttpsConnectionFeature](), hsc)
		if err == nil {
			return t.listen(tls.NewListener(l, config), app, cancellationToken)
		}
		panic("load tls configuration error: " + err.Error())
	}
	panic("cannot start https server, not found 'IServerCertificateFeature' in server features")
}

const maxDelay = time.Second * 30
var errTeapot = errors.New("418|")

func (t *Server) listen(listener net.Listener, app http.IHttpApplication, cancellationToken *threading.CancellationToken) threading.Task {
	cancellationToken.Register(func(a []any) {
		t._log.LogCore(core.GetType(t), logging.INFORMATION, "stopped")
		time.Sleep(time.Second)
		a[0].(net.Listener).Close()
	}, listener)
	return threading.RunTaskA1(func(p net.Listener) {
		defer p.Close()
		queue := threading.NewThreadQueueLocal(t._o.MaxConcurrentConnection().Get(), 0)
		var delay time.Duration
		for {
			rw, err := p.Accept()
			if err != nil {
				if _, ok := err.(net.Error); ok {
					if delay == maxDelay { break }
					if delay == 0 {
						delay = time.Second * 5
					} else {
						delay *= 2
					}
					if delay > maxDelay {
						delay = maxDelay
					}
					time.Sleep(delay)
					continue
				}
				t._log.LogCore(core.GetType(t), logging.ERROR, "server error: %s", err.Error())
				return
			}
			hcs := t._hcp.Get().(*internal.HttpConnectionStream)
			hcs.Ctor_(rw)
			hsr := t._hsp.Get().(*internal.HttpStreamReader)
			hsr.Ctor_(hcs, t._o.MaxRequestBufferSize().Get() + 4096)
			hsr.Lifetime().Set(threading.NewCancellationTokenSource())
			success := queue.QueueWorkItem(t.process, func(err error) {
				const size = 64 << 10
				buf := make([]byte, size)
				buf = buf[:runtime.Stack(buf, false)]
				t._log.Log(logging.ERROR, "%v\nhttp panic serving %v\n%s", err, rw.RemoteAddr().String(), buf)
				_ = rw.Close()
			}, app, hsr)
			if !success {
				t._log.Error("%s", "queue err")
				internal.HandleError(hsr.C, errTeapot)
				hcs.CloseAsync().ContinueWith(func(states ...any) {
					s0 := states[0].(*internal.HttpConnectionStream)
					s1 := states[1].(*internal.HttpStreamReader)
					t._hcp.Put(s0)
					t._hsp.Put(s1)
				}, hcs, hsr)
			}
		}
	}, cancellationToken, listener)
}

func (t *Server) process(states ...any) {
	signal := threading.CreateEventWaitHandle(threading.Auto)
	signal.Set()
	app := states[0].(http.IHttpApplication)
	hsr := states[1].(*internal.HttpStreamReader)
	hrs := t._rsp.Get().(*internal.HttpRequestStream)
	hrs.Ctor_(hsr, t._o.MaxRequestHeaderCount().Get(), t._o.MaxRequestBufferSize().Get())
	defer t.close(hrs)
	// 过滤无内容请求
	hrs.ReadTimeout().Set(0)
	buffered, err := hrs.Peek(4)
	if err != nil || string(buffered) == "" { return }
	//keep-alive时，使用信号量进行队头阻塞
	for <- signal.WaitOne(-1) {
		hsr.Lifetime().Get().Token().Register(func(states []any) {
			c := states[0].(*internal.HttpRequestStream)
			c.WriteByte(0x1)
			internal.HandleError(c.S.C, errors.New("500|server aborted"))
		}, hrs)
		hsr.ReadTimeout().Set(t._o.RequestHeadersTimeout().Get())
		//从构建器获取request特征对象缓存
		cache := t._b.GetFeatureReference()
		//执行构建器的特征数据构建委托
		fs, err := t._b.Invoke(cache, hrs)
		if err != nil {
			t._log.Error("%s%s", "http read request error: ", err.Error())
			internal.HandleError(hsr.C, err)
			return
		}
		//执行HTTP处理流程
		app.ProcessRequestAsync(app.CreateContext(fs)).ContinueWith(t.final, cache, hrs, signal)
	}
}

func (t *Server) final(states ...any) {
	c := states[0].(*features.FeatureReferences[internal.Cache])
	r := states[1].(*internal.HttpRequestStream)
	s := states[2].(threading.EventWaitHandle)
	r.S.Lifetime().Set(threading.NewCancellationTokenSource())
	defer t._b.Release(c)

	if !r.Readable() {
		s.Reset()
		return
	}

	//关闭request body
	c.Cache.Req.Body().Get().Close()
	//在此处等待request清理完成
	r.Abort()
	//根据错误类型处理连接
	err := r.Close()
	switch {
	case err == internal.ErrInternalServer || err == internal.ErrTooLarge || err == internal.ErrExpectUnsupported:
		internal.HandleError(r.S.C, err)
		s.Reset()
	case err == internal.ErrCloseAfterReply:
		s.Reset()
		return
	case err == internal.ErrMaxSizeAndClose || err == internal.ErrEarlyClose || err == internal.ErrCloseAndWait:
		r.CloseAsync().Wait()
		s.Reset()
		return
	default:
		//恢复读取超时设置，keep-alive
		r.ReadTimeout().Set(t._o.KeepAliveTimeout().Get())
	}
	//当前连接进入空闲状态，窥视读取缓冲区，等待客户端数据或连接超时错误
	if _, err := r.Peek(4); err != nil {
		//任何错误，则信号复位，线程返回
		s.Reset()
		return
	}
	r.S.C.Timestamp().Set(time.Now())
	//任何有效数据，关闭读超时限制
	r.ReadTimeout().Set(0)
	//信号置位
	s.Set()
}

func (t *Server) close(r *internal.HttpRequestStream) {
	_ = r.S.C.Close()
	t._hcp.Put(r.S.C)
	r.S.C = nil
	t._hsp.Put(r.S)
	r.S = nil
	t._rsp.Put(r)
}
