// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package banality

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	stdhttp "net/http"
	"testing"
	"time"

	"github.com/go-netcore/abs/http"

	httpfeatures "github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/session"
	"github.com/go-netcore/abs/security"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/abs/websockets"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

const testTaskTimeout = 5 * time.Second

type lifecycleApplication struct{}

func (lifecycleApplication) CreateContext(httpfeatures.IFeatureCollection) http.IHttpContext {
	return nil
}

func (lifecycleApplication) ProcessRequestAsync(http.IHttpContext) threading.Task {
	return threading.CompletedTask()
}

type responseApplication struct{}

func (responseApplication) CreateContext(features httpfeatures.IFeatureCollection) http.IHttpContext {
	return &responseContext{_features: features}
}

func (responseApplication) ProcessRequestAsync(ctx http.IHttpContext) threading.Task {
	response := httpfeatures.Get[httpfeatures.IHttpResponseFeature](ctx.Features())
	body := httpfeatures.Get[httpfeatures.IHttpResponseBodyFeature](ctx.Features())
	if response == nil || body == nil {
		return threading.CompletedTask()
	}
	response.StatusCode().Set(200)
	response.Headers().Set("Content-Type", "text/plain")
	if _, err := body.WriteBody([]byte("ok")); err != nil {
		return threading.CompletedTask()
	}
	return body.CompleteAsync()
}

var errSyntheticRequestFailure = errors.New("synthetic request failure")

type failingKeepAliveApplication struct{}

func (failingKeepAliveApplication) CreateContext(features httpfeatures.IFeatureCollection) http.IHttpContext {
	return &responseContext{_features: features}
}

func (failingKeepAliveApplication) ProcessRequestAsync(ctx http.IHttpContext) threading.Task {
	response := httpfeatures.Get[httpfeatures.IHttpResponseFeature](ctx.Features())
	body := httpfeatures.Get[httpfeatures.IHttpResponseBodyFeature](ctx.Features())
	if response == nil || body == nil {
		return threading.CompletedTask()
	}
	response.StatusCode().Set(200)
	response.Headers().Set("Content-Type", "text/plain")
	if _, err := body.WriteBody([]byte("ok")); err != nil {
		return threading.CompletedTask()
	}
	body.CompleteAsync().Wait()
	return threading.RunTaskWithError(func(...any) error {
		return errSyntheticRequestFailure
	}, nil)
}

type responseContext struct {
	_features httpfeatures.IFeatureCollection
}

func (t *responseContext) Request() http.IHttpRequest   { return nil }
func (t *responseContext) Response() http.IHttpResponse { return nil }
func (t *responseContext) Connection() http.IHttpConnection {
	return nil
}
func (t *responseContext) RequestServices() core.Property[core.IServiceProvider] {
	return nil
}
func (t *responseContext) RequestAborted() core.Property[*threading.CancellationToken] {
	return nil
}
func (t *responseContext) Session() core.Property[session.ISession] { return nil }
func (t *responseContext) Features() httpfeatures.IFeatureCollection {
	return t._features
}
func (t *responseContext) Items() map[any]any { return nil }
func (t *responseContext) GetItem(any) (any, bool) {
	return nil, false
}
func (t *responseContext) SetItem(any, any) {}
func (t *responseContext) RemoveItem(any)   {}
func (t *responseContext) Abort()           {}
func (t *responseContext) WebSocket() websockets.IWebSocketSupervisor {
	return nil
}
func (t *responseContext) User() core.Property[*security.ClaimsPrincipal] { return nil }

func newLifecycleServer(t *testing.T, addresses ...string) *Server {
	t.Helper()
	s := core.New[*Server]()
	feature := httpfeatures.Get[server.IServerAddressesFeature](s.Features())
	if feature == nil {
		t.Fatal("server addresses feature is missing")
	}
	for _, address := range addresses {
		feature.Addresses().Add(server.AddressString(address))
	}
	return s
}

func waitTask(t *testing.T, task threading.Task) {
	t.Helper()
	if task == nil {
		t.Fatal("task is nil")
	}
	select {
	case completed := <-task.AsyncWaitHandle().WaitOne(int(testTaskTimeout / time.Millisecond)):
		if !completed {
			t.Fatal("task did not complete before timeout")
		}
	case <-time.After(testTaskTimeout):
		t.Fatal("task wait timed out")
	}
}

func TestServerStartAsyncRejectsNilApplication(t *testing.T) {
	s := newLifecycleServer(t, "http://127.0.0.1:0")
	waitTask(t, s.StartAsync(nil, nil))
}

func TestServerStopAsyncBeforeStart(t *testing.T) {
	s := newLifecycleServer(t)
	waitTask(t, s.StopAsync(nil))
}

func TestServerStartAsyncIsIdempotent(t *testing.T) {
	s := newLifecycleServer(t, "http://127.0.0.1:0")
	source := threading.NewCancellationTokenSource()
	first := s.StartAsync(lifecycleApplication{}, source.Token())
	second := s.StartAsync(lifecycleApplication{}, source.Token())
	if first != second {
		t.Fatal("repeated StartAsync returned a different task")
	}
	source.Cancel()
	waitTask(t, first)
}

func TestServerStartAsyncHonorsAlreadyCanceledToken(t *testing.T) {
	s := newLifecycleServer(t, "http://127.0.0.1:0")
	source := threading.NewCancellationTokenSource()
	source.Cancel()
	waitTask(t, s.StartAsync(lifecycleApplication{}, source.Token()))
}

func TestServerStopAsyncClosesListener(t *testing.T) {
	s := newLifecycleServer(t, "http://127.0.0.1:0")
	task := s.StartAsync(lifecycleApplication{}, nil)
	waitTask(t, s.StopAsync(nil))
	waitTask(t, task)
}

func TestServerStartAsyncRejectsInvalidAddress(t *testing.T) {
	s := newLifecycleServer(t, "http://127.0.0.1:not-a-port")
	task := s.StartAsync(lifecycleApplication{}, nil)
	task.Wait()
	if err := threading.TaskErrorOf(task); err == nil {
		t.Fatal("invalid address did not return an error")
	}
}

func TestServerStartAsyncRequiresCertificateForHTTPS(t *testing.T) {
	s := newLifecycleServer(t, "https://127.0.0.1:0")
	task := s.StartAsync(lifecycleApplication{}, nil)
	task.Wait()
	if err := threading.TaskErrorOf(task); err == nil {
		t.Fatal("missing certificate did not return an error")
	}
}

func TestServerServesHTTPRequest(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("TCP listeners are unavailable: %v", err)
	}
	address := probe.Addr().String()
	_ = probe.Close()

	s := newLifecycleServer(t, "http://"+address)
	task := s.StartAsync(responseApplication{}, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, task)
	}()

	client := &stdhttp.Client{
		Timeout:   2 * time.Second,
		Transport: &stdhttp.Transport{Proxy: nil},
	}
	var response *stdhttp.Response
	for attempt := 0; attempt < 50; attempt++ {
		response, err = client.Get("http://" + address + "/")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != stdhttp.StatusOK {
		t.Fatalf("unexpected status: %d", response.StatusCode)
	}
	if string(payload) != "ok" {
		t.Fatalf("unexpected payload: %q", payload)
	}
}

func TestServerFinalRunsAfterFailedRequestTask(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("TCP listeners are unavailable: %v", err)
	}
	address := probe.Addr().String()
	_ = probe.Close()

	s := newLifecycleServer(t, "http://"+address)
	task := s.StartAsync(failingKeepAliveApplication{}, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, task)
	}()

	var connection net.Conn
	for attempt := 0; attempt < 50; attempt++ {
		connection, err = net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	reader := bufio.NewReader(connection)

	for index := 0; index < 2; index++ {
		if _, err := fmt.Fprintf(connection, "GET /request-%d HTTP/1.1\r\nHost: test\r\nConnection: keep-alive\r\n\r\n", index); err != nil {
			t.Fatalf("write request %d: %v", index, err)
		}
		response, err := stdhttp.ReadResponse(reader, &stdhttp.Request{Method: stdhttp.MethodGet})
		if err != nil {
			t.Fatalf("read response %d: %v", index, err)
		}
		payload, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if readErr != nil {
			t.Fatalf("read response body %d: %v", index, readErr)
		}
		if response.StatusCode != stdhttp.StatusOK || string(payload) != "ok" {
			t.Fatalf("response %d = %d %q, want 200 ok", index, response.StatusCode, payload)
		}
	}
}
