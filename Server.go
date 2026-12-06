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
	"fmt"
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
	_f   features.IFeatureCollection
	_o   *server.Options
	_c   *threading.CancellationTokenSource
	_b   *internal.FeaturesBuilder
	_log logging.ILogger

	_cmu         sync.Mutex
	_started     bool
	_stopping    bool
	_startTask   threading.Task
	_listeners   map[net.Listener]struct{}
	_connections map[*internal.HttpConnectionStream]struct{}
	_readers     map[*internal.HttpConnectionStream]*internal.HttpStreamReader
	_workers     sync.WaitGroup

	_hcp sync.Pool
	_hsp sync.Pool
	_rsp sync.Pool
}

func (t *Server) Ctor() {
	t._f = core.New[*features.FeatureCollection]()
	features.Set[server.IServerAddressesFeature](core.New[*internal.ServerAddressesFeature](), t._f)
	features.Set[server.IServerCertificateFeature](&internal.ServerCertificateFeature{}, t._f)
	t._o = core.New[*server.Options]()
	t._b = core.New[*internal.FeaturesBuilder](t._o)
	t._log = core.New[*logging.Logger]()
	t._hcp = sync.Pool{New: func() any { return &internal.HttpConnectionStream{} }}
	t._hsp = sync.Pool{New: func() any { return &internal.HttpStreamReader{} }}
	t._rsp = sync.Pool{New: func() any { return &internal.HttpRequestStream{} }}
	t._listeners = make(map[net.Listener]struct{})
	t._connections = make(map[*internal.HttpConnectionStream]struct{})
	t._readers = make(map[*internal.HttpConnectionStream]*internal.HttpStreamReader)
}

func (t *Server) Ctor_(builder *internal.FeaturesBuilder, options *server.Options, logger logging.ILogger) {
	t.Ctor()
	t._b = builder
	t._o = options
	t._log = logger
}

func (t *Server) Features() features.IFeatureCollection {
	if t == nil {
		return nil
	}
	return t._f
}

func (t *Server) StartAsync(app http.IHttpApplication, cancellationToken *threading.CancellationToken) threading.Task {
	if t == nil || app == nil {
		return threading.CompletedTask()
	}

	t._cmu.Lock()
	if t._started {
		task := t._startTask
		t._cmu.Unlock()
		if task != nil {
			return task
		}
		return threading.CompletedTask()
	}
	t._started = true
	t._stopping = false
	source := threading.NewCancellationTokenSource()
	t._c = source
	t._cmu.Unlock()

	source.Token().Register(func([]any) {
		t.shutdown()
	})
	if cancellationToken != nil {
		cancellationToken.Register(func(states []any) {
			states[0].(*threading.CancellationTokenSource).Cancel()
		}, source)
		if cancellationToken.IsCancel() {
			source.Cancel()
		}
	}
	if source.Token().IsCancel() {
		return threading.CompletedTask()
	}
	if t._b == nil || t._o == nil || t._log == nil {
		t.logError("server is not initialized")
		source.Cancel()
		return threading.CompletedTask()
	}
	t._b.Build(t._f, t._log, t._o.EnableLog().Get())
	addressFeature := features.Get[server.IServerAddressesFeature](t._f)
	addresses := make([]string, 0)
	if addressFeature != nil {
		addressFeature.Addresses().ForEach(func(_ int, item server.AddressString) {
			addresses = append(addresses, item.ToString())
		})
	}

	if len(addresses) == 0 {
		t.logError("server has no listening address")
		source.Cancel()
		return threading.CompletedTask()
	}
	tasks := make([]threading.Task, 0, len(addresses))
	token := source.Token()
	for _, address := range addresses {
		lower := strings.ToLower(address)
		switch {
		case strings.HasPrefix(lower, "https://"):
			tasks = append(tasks, t.http2(app, strings.TrimPrefix(address, "https://"), token))
		case strings.HasPrefix(lower, "http://"):
			tasks = append(tasks, t.http1(app, strings.TrimPrefix(address, "http://"), token))
		default:
			t.logError("unsupported server address: %s", address)
			source.Cancel()
		}
	}
	task := waitAllTasks(tasks...)
	t._cmu.Lock()
	t._startTask = task
	t._cmu.Unlock()
	return task
}

func (t *Server) StopAsync(cancellationToken *threading.CancellationToken) threading.Task {
	// 停机动作本身必须无条件执行。调用方 token 只用于取消等待，不能决定是否
	// 释放监听器、连接和请求生命周期。
	return threading.RunTask(func(...any) {
		if t == nil {
			return
		}
		t._cmu.Lock()
		t._stopping = true
		source := t._c
		startTask := t._startTask
		t._cmu.Unlock()
		if source != nil {
			source.Cancel()
		} else {
			t.shutdown()
		}
		_ = cancellationToken
		deadline := time.Now().Add(shutdownBarrierTimeout)
		waitTaskUntil(startTask, deadline)
		t.waitWorkers(deadline)
	}, nil)
}

const shutdownBarrierTimeout = 3 * time.Second

func waitAllTasks(tasks ...threading.Task) threading.Task {
	return threading.RunTaskWithError(func(states ...any) error {
		var result error
		for _, task := range tasks {
			if task != nil {
				task.Wait()
				if result == nil {
					result = threading.TaskErrorOf(task)
				}
			}
		}
		return result
	}, nil)
}

func waitTaskUntil(task threading.Task, deadline time.Time) bool {
	if task == nil {
		return true
	}
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return false
	}
	wait := task.AsyncWaitHandle().WaitOne(int(timeout / time.Millisecond))
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case completed := <-wait:
		return completed
	case <-timer.C:
		return false
	}
}

func (t *Server) http1(app http.IHttpApplication, addr string, cancellationToken *threading.CancellationToken) threading.Task {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return t.startupFailure("listen tcp error: %v", err)
	}
	t.logInfo("%c[1;40;32m%s%c[0m http://%s", 0x1b, "now listening on:", 0x1b, listener.Addr())
	return t.listen(listener, app, cancellationToken)
}

func (t *Server) http2(app http.IHttpApplication, addr string, cancellationToken *threading.CancellationToken) threading.Task {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return t.startupFailure("listen tcp error: %v", err)
	}
	cert := features.Get[server.IServerCertificateFeature](t._f)
	if cert == nil {
		_ = listener.Close()
		return t.startupFailure("cannot start https server, not found 'IServerCertificateFeature' in server features")
	}
	config, err := cert.GetTlsConfig(nil)
	if err != nil || config == nil {
		_ = listener.Close()
		if err == nil {
			err = errors.New("tls configuration is nil")
		}
		return t.startupFailure("load tls configuration error: %v", err)
	}
	connection := &internal.HttpsConnectionFeature{}
	connection.ClientCertificates().Set(config.Certificates)
	if t._b != nil {
		t._b.SetFeature(core.TypeOf[features.IHttpsConnectionFeature](), connection)
	}
	t.logInfo("%c[1;40;32m%s%c[0m https://%s", 0x1b, "now listening on:", 0x1b, listener.Addr())
	return t.listen(tls.NewListener(listener, config), app, cancellationToken)
}

func (t *Server) startupFailure(format string, args ...any) threading.Task {
	t.logError(format, args...)
	startupErr := fmt.Errorf(format, args...)
	t._cmu.Lock()
	source := t._c
	t._cmu.Unlock()
	if source != nil {
		source.Cancel()
	}
	return threading.RunTaskWithError(func(...any) error {
		return startupErr
	}, nil)
}

const maxDelay = time.Second * 30

var errTeapot = errors.New("418|")

func (t *Server) listen(listener net.Listener, app http.IHttpApplication, cancellationToken *threading.CancellationToken) threading.Task {
	if listener == nil || cancellationToken == nil {
		if listener != nil {
			_ = listener.Close()
		}
		return threading.CompletedTask()
	}
	t._cmu.Lock()
	if t._stopping {
		t._cmu.Unlock()
		_ = listener.Close()
		return threading.CompletedTask()
	}
	t._listeners[listener] = struct{}{}
	t._cmu.Unlock()

	cancellationToken.Register(func(states []any) {
		t.logInfo("stopped")
		_ = states[0].(net.Listener).Close()
	}, listener)

	return threading.RunTask(func(states ...any) {
		p := states[0].(net.Listener)
		defer func() {
			t._cmu.Lock()
			delete(t._listeners, p)
			t._cmu.Unlock()
			_ = p.Close()
		}()
		queue := threading.NewThreadQueueLocal(t._o.MaxConcurrentConnection().Get(), 0)
		var delay time.Duration
		for {
			connection, err := p.Accept()
			if err != nil {
				if cancellationToken.IsCancel() {
					return
				}
				netErr, temporary := err.(net.Error)
				if !temporary || !netErr.Temporary() {
					t.logError("server error: %v", err)
					return
				}
				delay = nextDelay(delay)
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-cancellationToken.Done():
					timer.Stop()
					return
				}
				continue
			}
			delay = 0
			stream := t._hcp.Get().(*internal.HttpConnectionStream)
			stream.Ctor_(connection)
			reader := t._hsp.Get().(*internal.HttpStreamReader)
			reader.Ctor_(stream, t._o.MaxRequestBufferSize().Get())
			reader.SetLifetime(threading.NewCancellationTokenSource())
			if !t.registerConnection(stream, reader) {
				_ = stream.Close()
				_ = reader.Close()
				reader.CloseLifetime()
				t._hcp.Put(stream)
				t._hsp.Put(reader)
				continue
			}
			t._workers.Add(1)
			success := queue.QueueWorkItem(t.process, func(err error) {
				const size = 64 << 10
				buf := make([]byte, size)
				buf = buf[:runtime.Stack(buf, false)]
				t.logError("%v\nhttp panic serving %v\n%s", err, connection.RemoteAddr(), buf)
			}, app, reader)
			if !success {
				t.logError("queue err")
				t._workers.Done()
				internal.HandleError(stream, errTeapot)
				t.unregisterConnection(stream)
				_ = stream.Close()
				_ = reader.Close()
				t._hcp.Put(stream)
				t._hsp.Put(reader)
			}
		}
	}, cancellationToken, listener)
}

func nextDelay(delay time.Duration) time.Duration {
	if delay == 0 {
		return 5 * time.Second
	}
	delay *= 2
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func (t *Server) registerConnection(connection *internal.HttpConnectionStream, reader *internal.HttpStreamReader) bool {
	t._cmu.Lock()
	defer t._cmu.Unlock()
	if t._stopping || connection == nil || reader == nil {
		return false
	}
	t._connections[connection] = struct{}{}
	t._readers[connection] = reader
	return true
}

func (t *Server) unregisterConnection(connection *internal.HttpConnectionStream) {
	if connection == nil {
		return
	}
	t._cmu.Lock()
	delete(t._connections, connection)
	delete(t._readers, connection)
	t._cmu.Unlock()
}

func (t *Server) shutdown() {
	t._cmu.Lock()
	t._stopping = true
	listeners := make([]net.Listener, 0, len(t._listeners))
	for listener := range t._listeners {
		listeners = append(listeners, listener)
	}
	connections := make([]*internal.HttpConnectionStream, 0, len(t._connections))
	for connection := range t._connections {
		connections = append(connections, connection)
	}
	readers := make([]*internal.HttpStreamReader, 0, len(t._readers))
	for _, reader := range t._readers {
		readers = append(readers, reader)
	}
	t._cmu.Unlock()
	for _, listener := range listeners {
		_ = listener.Close()
	}
	// 先取消请求生命周期并唤醒阻塞读取，再关闭底层连接。这样业务侧能先观察到
	// RequestAborted，连接 worker 也不会在关闭阶段无限等待。
	for _, reader := range readers {
		reader.CloseLifetime()
		reader.ReadTimeout().Set(-1)
	}
	for _, connection := range connections {
		_ = connection.Close()
	}
}

func (t *Server) waitWorkers(deadline time.Time) {
	if t == nil {
		return
	}
	done := make(chan struct{})
	threading.RunTask(func(...any) {
		t._workers.Wait()
		close(done)
	}, nil)
	timeout := time.Until(deadline)
	if timeout <= 0 {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}

func (t *Server) process(states ...any) {
	defer t._workers.Done()
	keepAlive := make(chan bool, 1)
	keepAlive <- true
	app, ok := states[0].(http.IHttpApplication)
	if !ok || app == nil {
		return
	}
	reader, ok := states[1].(*internal.HttpStreamReader)
	if !ok || reader == nil {
		return
	}
	request := t._rsp.Get().(*internal.HttpRequestStream)
	request.Ctor_(reader, t._o.MaxRequestHeaderCount().Get(), t._o.MaxRequestBufferSize().Get())
	defer t.close(request)
	request.ReadTimeout().Set(0)
	for {
		if !<-keepAlive {
			return
		}
		if !request.S.LifetimeActive() {
			return
		}
		request.ResetForNextRequest()
		request.BeginRequest()
		request.ReadTimeout().Set(t._o.RequestHeadersTimeout().Get())
		cache := t._b.GetFeatureReference()
		featureCollection, err := t._b.Invoke(cache, request)
		if err != nil {
			t.logError("http read request error: %v", err)
			request.S.C.WriteTimeout().Set(t._o.ResponseWriteTimeout().Get())
			internal.HandleError(reader.C, err)
			t._b.Release(cache)
			return
		}
		request.ReadTimeout().Set(t._o.RequestBodyTimeout().Get())
		task := app.ProcessRequestAsync(app.CreateContext(featureCollection))
		if task == nil {
			t.final(cache, request, keepAlive)
			continue
		}
		// 请求任务失败或取消时也必须执行 final，否则请求体、FeatureReference
		// 和 keep-alive 信号无法收尾。
		task.Finally(t.final, cache, request, keepAlive)
	}
}

func (t *Server) final(states ...any) {
	cache, ok := states[0].(*features.FeatureReferences[internal.Cache])
	if !ok || cache == nil {
		return
	}
	request, ok := states[1].(*internal.HttpRequestStream)
	if !ok || request == nil {
		return
	}
	keepAliveSignal, ok := states[2].(chan bool)
	if !ok || keepAliveSignal == nil {
		return
	}
	keepAlive := false
	defer func() { keepAliveSignal <- keepAlive }()
	defer t._b.Release(cache)
	defer t.resetRequestLifetime(request)

	if !request.Readable() {
		return
	}
	var bodyErr error
	if cache.Cache.Req != nil && cache.Cache.Req.Body().Get() != nil {
		bodyErr = cache.Cache.Req.Body().Get().Close()
	}
	request.Abort()
	request.FinishPeek()
	err := request.Close()
	responseStarted := cache.Cache.Wby != nil && cache.Cache.Wby.HasStarted()
	switch {
	case err == internal.ErrInternalServer || err == internal.ErrTooLarge || err == internal.ErrExpectUnsupported:
		if request.S != nil && request.S.C != nil {
			request.S.C.WriteTimeout().Set(t._o.ResponseWriteTimeout().Get())
		}
		internal.HandleErrorIfResponseNotStarted(request.S.C, cache.Cache.Wby, err)
		// 协议级错误或响应已经开始后，连接状态不再可信；不得继续等待
		// keep-alive 的下一请求，由 process 的 defer 关闭连接。
		return
	case err == internal.ErrCloseAfterReply:
		return
	case err == internal.ErrMaxSizeAndClose || err == internal.ErrEarlyClose || err == internal.ErrCloseAndWait:
		if !responseStarted && !t.isStopping() && request.S != nil && request.S.C != nil {
			request.S.C.WriteTimeout().Set(t._o.ResponseWriteTimeout().Get())
			internal.HandleError(request.S.C, requestBodyFailure(bodyErr))
		}
		return
	default:
		if bodyErr != nil && !responseStarted && !t.isStopping() {
			request.S.C.WriteTimeout().Set(t._o.ResponseWriteTimeout().Get())
			internal.HandleError(request.S.C, requestBodyFailure(bodyErr))
			return
		}
		request.ReadTimeout().Set(t._o.KeepAliveTimeout().Get())
	}
	if _, err := request.Peek(4); err != nil {
		return
	}
	if request.S != nil && request.S.C != nil {
		request.S.C.Timestamp().Set(time.Now())
	}
	request.ReadTimeout().Set(0)
	keepAlive = true
}

func (t *Server) close(request *internal.HttpRequestStream) {
	if request == nil {
		return
	}
	var (
		connection *internal.HttpConnectionStream
		reader     *internal.HttpStreamReader
	)
	if request.S != nil {
		reader = request.S
		connection = reader.C
	}
	if connection != nil {
		t.unregisterConnection(connection)
		reader.CloseLifetime()
		_ = connection.Close()
		if reader != nil {
			_ = reader.Close()
		}
		t._hcp.Put(connection)
	}
	if reader != nil {
		t._hsp.Put(reader)
	}
	request.S = nil
	t._rsp.Put(request)
}

func (t *Server) resetRequestLifetime(request *internal.HttpRequestStream) {
	if request == nil || request.S == nil {
		return
	}
	request.S.ResetLifetime()
}

func (t *Server) isStopping() bool {
	if t == nil {
		return true
	}
	t._cmu.Lock()
	defer t._cmu.Unlock()
	return t._stopping
}

func requestBodyFailure(err error) error {
	if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
		return errors.New("408|request body timeout")
	}
	return errors.New("400|incomplete request body")
}

func (t *Server) logError(format string, args ...any) {
	if t != nil && t._log != nil {
		t._log.Log(logging.ERROR, format, args...)
	}
}

func (t *Server) logInfo(format string, args ...any) {
	if t != nil && t._log != nil {
		t._log.Log(logging.INFORMATION, format, args...)
	}
}
