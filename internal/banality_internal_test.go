package internal

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	stdhttp "net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/core/threading"
)

func testBuilder(t *testing.T) *FeaturesBuilder {
	t.Helper()
	options := core.New[*server.Options]()
	options.EnableLog().Set(false)
	builder := core.New[*FeaturesBuilder](options)
	collection := core.New[*features.FeatureCollection]()
	builder.Build(collection, core.New[*logging.Logger](), false)
	return builder
}

func testRequestStream(t *testing.T, raw string) (*HttpRequestStream, *HttpConnectionStream, net.Conn) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	connection := core.New[*HttpConnectionStream](serverConn)
	reader := core.New[*HttpStreamReader](connection, int64(1<<20))
	reader.SetLifetime(threading.NewCancellationTokenSource())
	request := core.New[*HttpRequestStream](reader, 100, int64(1<<20))
	go func() {
		_, _ = io.WriteString(clientConn, raw)
	}()
	t.Cleanup(func() {
		_ = serverConn.Close()
		_ = clientConn.Close()
	})
	return request, connection, clientConn
}

func invokeRequest(t *testing.T, builder *FeaturesBuilder, raw string) (*features.FeatureReferences[Cache], *HttpRequestStream, *HttpConnectionStream, net.Conn, error) {
	t.Helper()
	request, connection, client := testRequestStream(t, raw)
	reference := builder.GetFeatureReference()
	_, err := builder.Invoke(reference, request)
	return reference, request, connection, client, err
}

func TestFeatureBuilderParsesRequestAndBody(t *testing.T) {
	builder := testBuilder(t)
	reference, _, connection, client, err := invokeRequest(t, builder, "POST /hello?x=1 HTTP/1.1\r\nHost: example.com\r\nContent-Length: 4\r\n\r\nbody")
	if err != nil {
		t.Fatalf("Invoke() error = %v", err)
	}
	defer builder.Release(reference)
	defer connection.Close()
	defer client.Close()

	if got := reference.Cache.Req.Method().Get(); got != methods.POST {
		t.Fatalf("method = %q, want POST", got)
	}
	if got := reference.Cache.Req.Protocol().Get(); got != "HTTP/1.1" {
		t.Fatalf("protocol = %q", got)
	}
	if got := reference.Cache.Req.Host().Get(); got != "example.com" {
		t.Fatalf("host = %q", got)
	}
	if got := reference.Cache.Req.Url().Get(); got == nil || got.Path != "/hello" || got.RawQuery != "x=1" {
		t.Fatalf("url = %#v", got)
	}
	body, err := io.ReadAll(reference.Cache.Req.Body().Get())
	if err != nil {
		t.Fatalf("ReadAll(body) error = %v", err)
	}
	if string(body) != "body" {
		t.Fatalf("body = %q", body)
	}
}

func TestChunkedBodyAcrossSmallReadsAndTrailer(t *testing.T) {
	request := &HttpRequestFeature{}
	request.Ctor_(nil, 1024)
	headers := header.NewDefaultHeader()
	request.Headers().Set(headers)
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       bufio.NewReader(strings.NewReader("4\r\nWiki\r\n5\r\npedia\r\n0\r\nX-Check: yes\r\n\r\n")),
		F:       request,
		MaxSize: 1024,
		C:       true,
	}

	var result []byte
	buffer := make([]byte, 2)
	for {
		n, err := body.Read(buffer)
		result = append(result, buffer[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read() error = %v", err)
		}
	}
	if string(result) != "Wikipedia" {
		t.Fatalf("body = %q", result)
	}
	trailer := request.Headers().Get().Trailer().Get()
	if trailer == nil || trailer.Get("X-Check") != "yes" {
		t.Fatalf("trailer = %#v", trailer)
	}
}

func TestChunkedBodyRejectsMalformedSize(t *testing.T) {
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       bufio.NewReader(strings.NewReader("zz\r\ndata\r\n0\r\n\r\n")),
		MaxSize: 1024,
		C:       true,
	}
	if _, err := body.Read(make([]byte, 16)); err == nil {
		t.Fatal("Read() accepted malformed chunk size")
	}
}

func TestRequestBodyRejectsOversizedNonChunkedBody(t *testing.T) {
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       strings.NewReader("hello"),
		MaxSize: 3,
	}
	data, err := io.ReadAll(body)
	if !errors.Is(err, errRequestBodyTooLarge) {
		t.Fatalf("ReadAll() error = %v, want %v", err, errRequestBodyTooLarge)
	}
	if len(data) > 3 {
		t.Fatalf("ReadAll() returned %d bytes, want at most 3", len(data))
	}
}

func TestRequestBodyRejectsOversizedChunkedTotal(t *testing.T) {
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       bufio.NewReader(strings.NewReader("3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n")),
		MaxSize: 5,
		C:       true,
	}
	data, err := io.ReadAll(body)
	if !errors.Is(err, errRequestBodyTooLarge) {
		t.Fatalf("ReadAll() error = %v, want %v", err, errRequestBodyTooLarge)
	}
	if len(data) > 5 {
		t.Fatalf("ReadAll() returned %d bytes, want at most 5", len(data))
	}
}

func TestMalformedRequestsReturnErrors(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{"extra request-line segment", "GET / HTTP/1.1 extra\r\nHost: example.com\r\n\r\n"},
		{"missing host", "GET / HTTP/1.1\r\n\r\n"},
		{"invalid content length", "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: nope\r\n\r\n"},
		{"content length and transfer encoding", "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n"},
		{"unsupported transfer encoding", "POST / HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: gzip\r\n\r\n"},
		{"malformed connect", "CONNECT [::1 HTTP/1.1\r\nHost: example.com\r\n\r\n"},
		{"malformed protocol", "GET / HTTP/1.x\r\nHost: example.com\r\n\r\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := testBuilder(t)
			reference, _, connection, client, err := invokeRequest(t, builder, test.raw)
			if err == nil {
				builder.Release(reference)
				t.Fatal("Invoke() error = nil, want error")
			}
			_ = connection.Close()
			_ = client.Close()
		})
	}
}

func TestBuildIsIdempotent(t *testing.T) {
	builder := testBuilder(t)
	first := builder.components.Count()
	collection := core.New[*features.FeatureCollection]()
	builder.Build(collection, core.New[*logging.Logger](), false)
	if second := builder.components.Count(); second != first {
		t.Fatalf("component count = %d after second Build, want %d", second, first)
	}
}

func TestConnectionCloseSemantics(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want error
	}{
		{"http11 default keep-alive", "GET / HTTP/1.1\r\nHost: example.com\r\n\r\n", nil},
		{"http11 close", "GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n", ErrCloseAfterReply},
		{"http10 default close", "GET / HTTP/1.0\r\n\r\n", ErrCloseAfterReply},
		{"http10 keep-alive", "GET / HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n", nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := testBuilder(t)
			reference, request, connection, client, err := invokeRequest(t, builder, test.raw)
			if err != nil {
				t.Fatalf("Invoke() error = %v", err)
			}
			defer builder.Release(reference)
			defer connection.Close()
			defer client.Close()
			if got := request.Close(); got != test.want {
				t.Fatalf("Close() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestUpgradeAndConnectionFeatureSafety(t *testing.T) {
	headers := header.NewDefaultHeader()
	headers.Set(header.Connection, "keep-alive, Upgrade")
	request := &HttpRequestFeature{}
	request.Ctor_(nil, 1024)
	request.Headers().Set(headers)
	upgrade := &HttpUpgradeFeature{_req: request}
	if !upgrade.IsUpgradableRequest() {
		t.Fatal("IsUpgradableRequest() = false for comma-separated Upgrade token")
	}

	connection := &HttpConnectionFeature{}
	connection.Ctor_(nil)
	connection.LocalAddress().Set("127.0.0.1:8080")
	connection.RemoteAddress().Set("[::1]:54321")
	if got := connection.LocalPort().Get(); got != 8080 {
		t.Fatalf("LocalPort() = %d", got)
	}
	if got := connection.RemotePort().Get(); got != 54321 {
		t.Fatalf("RemotePort() = %d", got)
	}
	connection.LocalAddress().Set("invalid")
	if got := connection.LocalPort().Get(); got != -1 {
		t.Fatalf("LocalPort(invalid) = %d", got)
	}

	certificate := &ServerCertificateFeature{}
	if _, err := certificate.GetTlsConfig(nil); err == nil {
		t.Fatal("GetTlsConfig() accepted empty certificate")
	}
	certificate.Ctor_("/not/exist/cert.pem", "/not/exist/key.pem")
	if _, err := certificate.GetTlsConfig(nil); err == nil {
		t.Fatal("GetTlsConfig() accepted invalid certificate files")
	}

	logger := &HttpLoggingFeature{}
	logger.Request(nil)
	logger.Response(nil, nil)
	logger.Log(logging.ERROR, "ignored")
}

func TestConnectionStreamBounds(t *testing.T) {
	stream := &HttpConnectionStream{}
	if _, err := stream.WriteAt([]byte("x"), 1); err == nil {
		t.Fatal("WriteAt() accepted non-zero offset")
	}
	if _, err := stream.ReadAt(nil, -1); err == nil {
		t.Fatal("ReadAt() accepted negative offset")
	}
	if err := stream.ReadSectionAsync(make([]byte, 1), 0, 2, nil).Result(); err == nil {
		t.Fatal("ReadSectionAsync() accepted count larger than buffer")
	}

	reader := core.New[*HttpStreamReader]()
	if err := reader.ReadSectionAsync(nil, 1, 1, nil).Result(); err == nil {
		t.Fatal("ReadSectionAsync() accepted invalid offset")
	}
}

func newResponseFixture(t *testing.T, protocol string, method methods.HttpMethod) (*HttpResponseBodyFeature, *HttpConnectionStream, net.Conn, *HttpRequestFeature) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	connection := core.New[*HttpConnectionStream](serverConn)
	options := core.New[*server.Options]()
	responseStream := core.New[*HttpResponseStream](connection, options)
	request := &HttpRequestFeature{}
	request.Ctor_(nil, 1024)
	request.Protocol().Set(protocol)
	request.ProtoMajor().Set(1)
	if protocol == "HTTP/1.0" {
		request.ProtoMinor().Set(0)
	} else {
		request.ProtoMinor().Set(1)
	}
	request.Method().Set(method)
	request.Url().Set(&url.URL{Path: "/"})
	request.Headers().Set(header.NewDefaultHeader())
	response := core.New[*HttpResponseFeature](request, responseStream)
	body := &HttpResponseBodyFeature{}
	body.Ctor_(response, nil)
	t.Cleanup(func() {
		_ = serverConn.Close()
		_ = clientConn.Close()
	})
	return body, connection, clientConn, request
}

func completeAndReadResponse(t *testing.T, body *HttpResponseBodyFeature, server *HttpConnectionStream, client net.Conn) string {
	t.Helper()
	result := readClientAsync(client)
	body.CompleteAsync().Wait()
	_ = server.Close()
	return waitClientRead(t, result)
}

func readClientAsync(client net.Conn) <-chan string {
	result := make(chan string, 1)
	go func() {
		_ = client.SetReadDeadline(time.Now().Add(time.Second))
		data, _ := io.ReadAll(client)
		result <- string(data)
	}()
	return result
}

func waitClientRead(t *testing.T, result <-chan string) string {
	t.Helper()
	select {
	case data := <-result:
		return data
	case <-time.After(2 * time.Second):
		t.Fatal("timed out reading response")
		return ""
	}
}

func TestResponseUsesSingleContentLengthAndHeaderBlock(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.GET)
	if _, err := body.WriteBody([]byte("hello")); err != nil {
		t.Fatalf("WriteBody() error = %v", err)
	}
	wire := completeAndReadResponse(t, body, connection, client)
	if !strings.HasPrefix(wire, "HTTP/1.1 200 OK\r\n") {
		t.Fatalf("wire status = %q", wire)
	}
	if strings.Count(wire, "Content-Length: 5\r\n") != 1 {
		t.Fatalf("wire content-length = %q", wire)
	}
	if !strings.HasSuffix(wire, "\r\n\r\nhello") {
		t.Fatalf("wire body = %q", wire)
	}
}

func TestResponseStreamsAfterStartWithoutBodyBuffer(t *testing.T) {
	body, _, client, _ := newResponseFixture(t, "HTTP/1.1", methods.GET)
	const size = 32 << 10
	payload := bytes.Repeat([]byte("x"), size)
	body.F.Headers().Set(header.ContentLength, strconv.Itoa(size))

	type streamResult struct {
		data []byte
		err  error
	}
	result := make(chan streamResult, 1)
	go func() {
		reader := bufio.NewReader(client)
		response, err := stdhttp.ReadResponse(reader, &stdhttp.Request{Method: stdhttp.MethodGet})
		if err != nil {
			result <- streamResult{err: err}
			return
		}
		defer response.Body.Close()
		data := make([]byte, size)
		_, err = io.ReadFull(response.Body, data)
		result <- streamResult{data: data, err: err}
	}()

	started := body.StartAsync(nil)
	started.Wait()
	if started.IsCanceled() {
		t.Fatal("StartAsync() was canceled")
	}
	if body._body != nil {
		t.Fatal("started response still holds a body buffer")
	}
	if n, err := body.WriteBody(payload); err != nil || n != size {
		t.Fatalf("WriteBody() = %d, %v", n, err)
	}
	select {
	case streamed := <-result:
		if streamed.err != nil {
			t.Fatalf("read streamed response: %v", streamed.err)
		}
		if !bytes.Equal(streamed.data, payload) {
			t.Fatal("streamed response body differs from payload")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("response body was not written before CompleteAsync")
	}
	body.CompleteAsync().Wait()
}

func TestResponseKeepsPreStartBodyOrdered(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.GET)
	result := readClientAsync(client)
	body.F.Headers().Set(header.ContentLength, "10")
	if _, err := body.WriteBody([]byte("hello")); err != nil {
		t.Fatalf("pre-start WriteBody() error = %v", err)
	}
	started := body.StartAsync(nil)
	started.Wait()
	if started.IsCanceled() {
		t.Fatal("StartAsync() was canceled")
	}
	if _, err := body.WriteBody([]byte("world")); err != nil {
		t.Fatalf("post-start WriteBody() error = %v", err)
	}
	body.CompleteAsync().Wait()
	_ = connection.Close()
	wire := waitClientRead(t, result)
	if !strings.HasSuffix(wire, "\r\n\r\nhelloworld") {
		t.Fatalf("wire body = %q, want concatenated writes", wire)
	}
}

func TestResponseOverridesMismatchedContentLength(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.GET)
	body.F.Headers().Set(header.ContentLength, "99")
	if _, err := body.WriteBody([]byte("ok")); err != nil {
		t.Fatalf("WriteBody() error = %v", err)
	}
	wire := completeAndReadResponse(t, body, connection, client)
	if strings.Contains(wire, "Content-Length: 99\r\n") {
		t.Fatalf("wire kept mismatched content-length: %q", wire)
	}
	if !strings.Contains(wire, "Content-Length: 2\r\n") || !strings.HasSuffix(wire, "\r\n\r\nok") {
		t.Fatalf("wire content-length/body = %q", wire)
	}
}

func TestResponseChunkedAfterEarlyStart(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.GET)
	result := readClientAsync(client)
	body.StartAsync(nil).Wait()
	if _, err := body.WriteBody([]byte("hello")); err != nil {
		t.Fatalf("WriteBody() error = %v", err)
	}
	body.CompleteAsync().Wait()
	_ = connection.Close()
	wire := waitClientRead(t, result)
	if strings.Contains(wire, "Content-Length") {
		t.Fatalf("chunked response contains Content-Length: %q", wire)
	}
	if !strings.Contains(wire, "Transfer-Encoding: chunked\r\n") {
		t.Fatalf("chunked response missing Transfer-Encoding: %q", wire)
	}
	if !strings.HasSuffix(wire, "5\r\nhello\r\n0\r\n\r\n") {
		t.Fatalf("chunked body = %q", wire)
	}
}

func TestHeadResponseKeepsContentLengthWithoutBody(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.HEAD)
	if _, err := body.WriteBody([]byte("hello")); err != nil {
		t.Fatalf("WriteBody() error = %v", err)
	}
	wire := completeAndReadResponse(t, body, connection, client)
	if !strings.Contains(wire, "Content-Length: 5\r\n") {
		t.Fatalf("HEAD response missing Content-Length: %q", wire)
	}
	if strings.HasSuffix(wire, "hello") {
		t.Fatalf("HEAD response contains body: %q", wire)
	}
}

func TestResponseNoBodyStatus(t *testing.T) {
	body, connection, client, request := newResponseFixture(t, "HTTP/1.1", methods.GET)
	request.Method().Set(methods.GET)
	body.F.StatusCode().Set(204)
	if _, err := body.WriteBody([]byte("ignored")); err != nil {
		t.Fatalf("WriteBody() error = %v", err)
	}
	wire := completeAndReadResponse(t, body, connection, client)
	if strings.Contains(wire, "Content-Length") || strings.Contains(wire, "Transfer-Encoding") {
		t.Fatalf("204 response contains framing headers: %q", wire)
	}
	if strings.HasSuffix(wire, "ignored") {
		t.Fatalf("204 response contains body: %q", wire)
	}
}

func TestResponseStreamRejectsOversizedNonChunkedBody(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	connection := core.New[*HttpConnectionStream](serverConn)
	options := core.New[*server.Options]()
	options.MaxResponseBufferSize().Set(2)
	stream := core.New[*HttpResponseStream](connection, options)
	if err := stream.WriteAsync([]byte("hello"), nil).Result(); err == nil {
		t.Fatal("WriteAsync() accepted oversized non-chunked body")
	}
}

func TestResponseStreamWriteTimeoutBoundsBlockedClient(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	connection := core.New[*HttpConnectionStream](serverConn)
	options := core.New[*server.Options]()
	options.ResponseWriteTimeout().Set(20 * time.Millisecond)
	stream := core.New[*HttpResponseStream](connection, options)

	started := time.Now()
	err := stream.WriteAsync(make([]byte, 8<<10), nil).Result()
	if err == nil {
		t.Fatal("blocked response write did not time out")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("blocked response write took %v, want bounded by response write timeout", elapsed)
	}
}

func TestOptionsMaxRequestBufferSizeDoesNotMutateBodyLimit(t *testing.T) {
	options := core.New[*server.Options]()
	options.MaxRequestBodySize().Set(64)
	options.MaxRequestBufferSize().Set(128)
	if got := options.MaxRequestBufferSize().Get(); got != 128 {
		t.Fatalf("MaxRequestBufferSize() = %d", got)
	}
	if got := options.MaxRequestBodySize().Get(); got != 64 {
		t.Fatalf("MaxRequestBodySize() = %d, want 64", got)
	}
}

func TestChunkedTrailerRejectsOversizedBlock(t *testing.T) {
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       bufio.NewReader(bytes.NewReader([]byte("0\r\n" + strings.Repeat("X-Long: value\r\n", 5000) + "\r\n"))),
		MaxSize: 1024,
		C:       true,
	}
	if _, err := io.ReadAll(body); !errors.Is(err, errTrailerTooLarge) {
		t.Fatalf("ReadAll() error = %v, want %v", err, errTrailerTooLarge)
	}
}

func TestChunkedTrailerRejectsMalformedField(t *testing.T) {
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       bufio.NewReader(bytes.NewReader([]byte("0\r\nnot-a-header\r\n\r\n"))),
		MaxSize: 1024,
		C:       true,
	}
	if _, err := io.ReadAll(body); !errors.Is(err, errMalformedTrailer) {
		t.Fatalf("ReadAll() error = %v, want %v", err, errMalformedTrailer)
	}
}
