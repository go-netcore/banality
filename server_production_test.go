package banality

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	stdhttp "net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-netcore/abs/http"
	httpfeatures "github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/banality/internal"
	"github.com/go-netcore/core/threading"
)

type echoBodyApplication struct {
	calls atomic.Int32
}

func (t *echoBodyApplication) CreateContext(features httpfeatures.IFeatureCollection) http.IHttpContext {
	return &responseContext{_features: features}
}

func (t *echoBodyApplication) ProcessRequestAsync(ctx http.IHttpContext) threading.Task {
	t.calls.Add(1)
	request := httpfeatures.Get[httpfeatures.IHttpRequestFeature](ctx.Features())
	response := httpfeatures.Get[httpfeatures.IHttpResponseFeature](ctx.Features())
	body := httpfeatures.Get[httpfeatures.IHttpResponseBodyFeature](ctx.Features())
	payload, err := io.ReadAll(request.Body().Get())
	if err != nil {
		response.StatusCode().Set(stdhttp.StatusBadRequest)
		return threading.CompletedTask()
	}
	response.StatusCode().Set(stdhttp.StatusOK)
	response.Headers().Set("Content-Length", strconv.Itoa(len(payload)))
	response.Headers().Set("Content-Type", "text/plain")
	if _, err := body.WriteBody(payload); err != nil {
		return threading.CompletedTask()
	}
	return body.CompleteAsync()
}

type abortAwareApplication struct {
	started sync.Once
	aborted sync.Once
	start   chan struct{}
	done    chan struct{}
}

func newAbortAwareApplication() *abortAwareApplication {
	return &abortAwareApplication{start: make(chan struct{}), done: make(chan struct{})}
}

func (t *abortAwareApplication) CreateContext(features httpfeatures.IFeatureCollection) http.IHttpContext {
	return &responseContext{_features: features}
}

func (t *abortAwareApplication) ProcessRequestAsync(ctx http.IHttpContext) threading.Task {
	lifetime := httpfeatures.Get[httpfeatures.IHttpRequestLifetimeFeature](ctx.Features())
	var token *threading.CancellationToken
	if lifetime != nil {
		token = lifetime.RequestAborted().Get()
	}
	t.started.Do(func() { close(t.start) })
	return threading.RunTask(func(...any) {
		if token != nil {
			<-token.Done()
		}
		t.aborted.Do(func() { close(t.done) })
	}, nil)
}

type slowReaderApplication struct {
	failed sync.Once
	done   chan struct{}
}

func newSlowReaderApplication() *slowReaderApplication {
	return &slowReaderApplication{done: make(chan struct{})}
}

func (t *slowReaderApplication) CreateContext(features httpfeatures.IFeatureCollection) http.IHttpContext {
	return &responseContext{_features: features}
}

func (t *slowReaderApplication) ProcessRequestAsync(ctx http.IHttpContext) threading.Task {
	response := httpfeatures.Get[httpfeatures.IHttpResponseFeature](ctx.Features())
	body := httpfeatures.Get[httpfeatures.IHttpResponseBodyFeature](ctx.Features())
	response.StatusCode().Set(stdhttp.StatusOK)
	response.Headers().Set("Content-Length", strconv.FormatInt(128<<20, 10))
	body.StartAsync(nil).Wait()
	chunk := bytes.Repeat([]byte("x"), 64<<10)
	for index := 0; index < 2048; index++ {
		if _, err := body.WriteBody(chunk); err != nil {
			t.failed.Do(func() { close(t.done) })
			return threading.CompletedTask()
		}
	}
	return body.CompleteAsync()
}

type startedResponseErrorApplication struct {
	finished sync.Once
	done     chan struct{}
}

func newStartedResponseErrorApplication() *startedResponseErrorApplication {
	return &startedResponseErrorApplication{done: make(chan struct{})}
}

func (t *startedResponseErrorApplication) CreateContext(features httpfeatures.IFeatureCollection) http.IHttpContext {
	return &responseContext{_features: features}
}

func (t *startedResponseErrorApplication) ProcessRequestAsync(ctx http.IHttpContext) threading.Task {
	request := httpfeatures.Get[httpfeatures.IHttpRequestFeature](ctx.Features())
	response := httpfeatures.Get[httpfeatures.IHttpResponseFeature](ctx.Features())
	body := httpfeatures.Get[httpfeatures.IHttpResponseBodyFeature](ctx.Features())
	response.StatusCode().Set(stdhttp.StatusOK)
	body.StartAsync(nil).Wait()
	_ = request.Stream().Get().WriteByte(internal.ServerErr)
	t.finished.Do(func() { close(t.done) })
	return threading.CompletedTask()
}

func TestServerKeepAliveBudgetAndBodyLimitAreIndependent(t *testing.T) {
	address := reserveTCPAddress(t)
	s := newLifecycleServer(t, "http://"+address)
	s._o.MaxRequestBufferSize().Set(256)
	s._o.MaxRequestBodySize().Set(8192)
	application := &echoBodyApplication{}
	startTask := s.StartAsync(application, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, startTask)
	}()

	connection := dialServer(t, address)
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(10 * time.Second))
	reader := bufio.NewReader(connection)

	for index := 0; index < 8; index++ {
		if _, err := fmt.Fprintf(connection, "GET /%d HTTP/1.1\r\nHost: test\r\nConnection: keep-alive\r\n\r\n", index); err != nil {
			t.Fatalf("write keep-alive request %d: %v", index, err)
		}
		response := readHTTPResponse(t, reader, stdhttp.MethodGet)
		if response.StatusCode != stdhttp.StatusOK {
			t.Fatalf("keep-alive request %d status = %d", index, response.StatusCode)
		}
		_ = response.Body.Close()
	}

	body := strings.Repeat("a", 4096)
	writeRequestBody(t, connection, "/body", body, false)
	response := readHTTPResponse(t, reader, stdhttp.MethodPost)
	echoed, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil || response.StatusCode != stdhttp.StatusOK || len(echoed) != len(body) {
		t.Fatalf("plain body response = %d, %d bytes, error %v", response.StatusCode, len(echoed), err)
	}

	writeRequestBody(t, connection, "/chunked", body, true)
	response = readHTTPResponse(t, reader, stdhttp.MethodPost)
	echoed, err = io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil || response.StatusCode != stdhttp.StatusOK || len(echoed) != len(body) {
		t.Fatalf("chunked body response = %d, %d bytes, error %v", response.StatusCode, len(echoed), err)
	}

	before := application.calls.Load()
	if _, err := fmt.Fprintf(connection, "POST /too-large HTTP/1.1\r\nHost: test\r\nContent-Length: 8193\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatalf("write oversized request: %v", err)
	}
	response = readHTTPResponse(t, reader, stdhttp.MethodPost)
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != stdhttp.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d, want 413", response.StatusCode)
	}
	if calls := application.calls.Load(); calls != before {
		t.Fatalf("oversized body reached application: calls %d -> %d", before, calls)
	}
}

func TestServerCancelsRequestWhenClientDisconnects(t *testing.T) {
	address := reserveTCPAddress(t)
	application := newAbortAwareApplication()
	s := newLifecycleServer(t, "http://"+address)
	startTask := s.StartAsync(application, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, startTask)
	}()

	connection := dialServer(t, address)
	if _, err := io.WriteString(connection, "GET /abort HTTP/1.1\r\nHost: test\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	waitSignal(t, application.start, "application start")
	_ = connection.Close()
	waitSignal(t, application.done, "request cancellation")
}

func TestServerStopCancelsInFlightRequest(t *testing.T) {
	address := reserveTCPAddress(t)
	application := newAbortAwareApplication()
	s := newLifecycleServer(t, "http://"+address)
	startTask := s.StartAsync(application, nil)
	connection := dialServer(t, address)
	defer connection.Close()
	if _, err := io.WriteString(connection, "GET /stop HTTP/1.1\r\nHost: test\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	waitSignal(t, application.start, "application start")
	waitTask(t, s.StopAsync(nil))
	waitSignal(t, application.done, "shutdown cancellation")
	waitTask(t, startTask)
}

func TestServerResponseWriteTimeoutBoundsNonReadingClient(t *testing.T) {
	address := reserveTCPAddress(t)
	application := newSlowReaderApplication()
	s := newLifecycleServer(t, "http://"+address)
	s._o.ResponseWriteTimeout().Set(50 * time.Millisecond)
	startTask := s.StartAsync(application, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, startTask)
	}()

	connection := dialServer(t, address)
	defer connection.Close()
	if _, err := io.WriteString(connection, "GET /slow-reader HTTP/1.1\r\nHost: test\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	waitSignal(t, application.done, "blocked response write")
}

func TestServerDoesNotAppendErrorAfterResponseStarted(t *testing.T) {
	address := reserveTCPAddress(t)
	application := newStartedResponseErrorApplication()
	s := newLifecycleServer(t, "http://"+address)
	startTask := s.StartAsync(application, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, startTask)
	}()

	connection := dialServer(t, address)
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	readDone := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(connection)
		readDone <- data
	}()
	if _, err := io.WriteString(connection, "GET /started HTTP/1.1\r\nHost: test\r\n\r\n"); err != nil {
		t.Fatalf("write request: %v", err)
	}
	waitSignal(t, application.done, "application response start")
	data := <-readDone
	if count := bytes.Count(data, []byte("HTTP/1.1 ")); count != 1 {
		t.Fatalf("wire contains %d HTTP status lines: %q", count, data)
	}
}

func TestServerDrainsUnreadBodyBeforeKeepAlive(t *testing.T) {
	address := reserveTCPAddress(t)
	s := newLifecycleServer(t, "http://"+address)
	startTask := s.StartAsync(responseApplication{}, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, startTask)
	}()

	connection := dialServer(t, address)
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	reader := bufio.NewReader(connection)
	if _, err := io.WriteString(connection, "POST /drain HTTP/1.1\r\nHost: test\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\ndata"); err != nil {
		t.Fatalf("write POST: %v", err)
	}
	post := readHTTPResponse(t, reader, stdhttp.MethodPost)
	postPayload, _ := io.ReadAll(post.Body)
	_ = post.Body.Close()
	if post.StatusCode != stdhttp.StatusOK || string(postPayload) != "ok" {
		t.Fatalf("POST response = %d %q", post.StatusCode, postPayload)
	}

	if _, err := io.WriteString(connection, "GET /after-drain HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"); err != nil {
		t.Fatalf("write GET after drain: %v", err)
	}
	get := readHTTPResponse(t, reader, stdhttp.MethodGet)
	getPayload, _ := io.ReadAll(get.Body)
	_ = get.Body.Close()
	if get.StatusCode != stdhttp.StatusOK || string(getPayload) != "ok" {
		t.Fatalf("GET after drain = %d %q", get.StatusCode, getPayload)
	}
}

func TestServerBodylessPeekKeepsKeepAliveRequestsAligned(t *testing.T) {
	address := reserveTCPAddress(t)
	s := newLifecycleServer(t, "http://"+address)
	startTask := s.StartAsync(responseApplication{}, nil)
	defer func() {
		waitTask(t, s.StopAsync(nil))
		waitTask(t, startTask)
	}()

	connection := dialServer(t, address)
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(15 * time.Second))
	reader := bufio.NewReader(connection)
	const requests = 3000
	request := "GET /keep-alive HTTP/1.1\r\nHost: test\r\nConnection: keep-alive\r\n\r\n"
	for index := 0; index < requests; index++ {
		if _, err := io.WriteString(connection, request); err != nil {
			t.Fatalf("write request %d: %v", index, err)
		}
		response := readHTTPResponse(t, reader, stdhttp.MethodGet)
		payload, err := io.ReadAll(response.Body)
		closeErr := response.Body.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("read request %d body: read=%v close=%v", index, err, closeErr)
		}
		if response.StatusCode != stdhttp.StatusOK || string(payload) != "ok" {
			t.Fatalf("request %d response = %d %q", index, response.StatusCode, payload)
		}
	}
}

func reserveTCPAddress(t *testing.T) string {
	t.Helper()
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("TCP listeners are unavailable: %v", err)
	}
	address := probe.Addr().String()
	_ = probe.Close()
	return address
}

func dialServer(t *testing.T, address string) net.Conn {
	t.Helper()
	var connection net.Conn
	var err error
	for attempt := 0; attempt < 100; attempt++ {
		connection, err = net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			return connection
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("dial %s: %v", address, err)
	return nil
}

func readHTTPResponse(t *testing.T, reader *bufio.Reader, method string) *stdhttp.Response {
	t.Helper()
	response, err := stdhttp.ReadResponse(reader, &stdhttp.Request{Method: method})
	if err != nil {
		t.Fatalf("ReadResponse() error = %v", err)
	}
	return response
}

func writeRequestBody(t *testing.T, connection net.Conn, path, body string, chunked bool) {
	t.Helper()
	if chunked {
		if _, err := fmt.Fprintf(connection, "POST %s HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n%x\r\n%s\r\n0\r\n\r\n", path, len(body), body); err != nil {
			t.Fatalf("write chunked request: %v", err)
		}
		return
	}
	if _, err := fmt.Fprintf(connection, "POST %s HTTP/1.1\r\nHost: test\r\nContent-Length: %d\r\nConnection: keep-alive\r\n\r\n%s", path, len(body), body); err != nil {
		t.Fatalf("write request body: %v", err)
	}
}

func waitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

var _ = server.AddressString("")
