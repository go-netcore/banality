package internal

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-netcore/abs/http/header"
	"github.com/go-netcore/abs/http/methods"
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/threading"
)

func TestStrictRequestFramingRejectsLenientForms(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{"http12", "GET / HTTP/1.2\r\nHost: example.com\r\n\r\n"},
		{"signed content length", "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: +5\r\n\r\nhello"},
		{"internal content length space", "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 5 5\r\n\r\nhello"},
		{"comma content length", "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 5, 5\r\n\r\nhello"},
		{"obsolete folding", "GET / HTTP/1.1\r\nHost: example.com\r\nX-Test: one\r\n two\r\n\r\n"},
		{"bad expect", "POST / HTTP/1.1\r\nHost: example.com\r\nExpect: 100-continue, other\r\n\r\n"},
		{"duplicate transfer encoding", "POST / HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked, chunked\r\n\r\n"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := testBuilder(t)
			reference, _, connection, client, err := invokeRequest(t, builder, test.raw)
			if err == nil {
				builder.Release(reference)
				t.Fatal("Invoke() accepted lenient request framing")
			}
			_ = connection.Close()
			_ = client.Close()
		})
	}
}

func TestContentLengthAboveBodyLimitRejectedBeforeBodyRead(t *testing.T) {
	builder := testBuilder(t)
	builder.ops.MaxRequestBodySize().Set(4)
	reference, _, connection, client, err := invokeRequest(t, builder, "POST / HTTP/1.1\r\nHost: example.com\r\nContent-Length: 5\r\n\r\nhello")
	defer builder.Release(reference)
	if err == nil || !strings.HasPrefix(err.Error(), "413|") {
		t.Fatalf("Invoke() error = %v, want 413", err)
	}
	_ = connection.Close()
	_ = client.Close()
}

func TestChunkSizeRejectsWhitespaceAndSigns(t *testing.T) {
	for _, payload := range []string{" 3\r\nabc\r\n0\r\n\r\n", "+3\r\nabc\r\n0\r\n\r\n", "3 \r\nabc\r\n0\r\n\r\n"} {
		body := &HttpRequestBodyStream{
			S:       &HttpConnectionStream{},
			R:       bufio.NewReader(strings.NewReader(payload)),
			MaxSize: 1024,
			C:       true,
		}
		if _, err := io.ReadAll(body); !errors.Is(err, errMalformedChunk) {
			t.Fatalf("ReadAll(%q) error = %v, want malformed chunk", payload, err)
		}
	}
}

func TestRequestBodyTimeoutBoundsSlowClient(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	connection := core.New[*HttpConnectionStream](serverConn)
	connection.ReadTimeout().Set(40 * time.Millisecond)
	reader := core.New[*HttpStreamReader](connection, int64(1<<20))
	reader.SetLifetime(threading.NewCancellationTokenSource())
	request := core.New[*HttpRequestStream](reader, 100, int64(1<<20))
	body := &HttpRequestBodyStream{S: request, R: io.LimitReader(request, 5), MaxSize: 16}
	defer body.Close()

	go func() {
		_, _ = io.WriteString(clientConn, "abc")
	}()
	started := time.Now()
	_, err := io.ReadFull(body, make([]byte, 5))
	if err == nil {
		t.Fatal("slow request body did not time out")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("slow body timed out after %v", elapsed)
	}
	if request.BodyError() == nil {
		t.Fatal("body timeout did not mark the request as failed")
	}
	if got := request.Close(); got != ErrCloseAndWait {
		t.Fatalf("Close() = %v, want ErrCloseAndWait", got)
	}
}

func TestIncompleteContentLengthBodyIsRejected(t *testing.T) {
	body := &HttpRequestBodyStream{
		S:       &HttpConnectionStream{},
		R:       io.LimitReader(strings.NewReader("abc"), 5),
		MaxSize: 16,
	}
	if _, err := io.ReadAll(body); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadAll() error = %v, want unexpected EOF", err)
	}
}

func TestStreamingHeadSuppressesBody(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.HEAD)
	result := readClientAsync(client)
	body.F.Headers().Set(header.ContentLength, "5")
	body.StartAsync(nil).Wait()
	if _, err := body.WriteBody([]byte("hello")); err != nil {
		t.Fatalf("WriteBody() error = %v", err)
	}
	body.CompleteAsync().Wait()
	_ = connection.Close()
	wire := waitClientRead(t, result)
	if !strings.Contains(wire, "Content-Length: 5\r\n") {
		t.Fatalf("HEAD response missing Content-Length: %q", wire)
	}
	if strings.HasSuffix(wire, "hello") {
		t.Fatalf("HEAD streaming response emitted body: %q", wire)
	}
}

func TestHandleErrorDoesNotAppendAfterResponseStarted(t *testing.T) {
	body, connection, client, _ := newResponseFixture(t, "HTTP/1.1", methods.GET)
	readDone := make(chan []byte, 1)
	go func() {
		_ = client.SetReadDeadline(time.Now().Add(time.Second))
		data, _ := io.ReadAll(client)
		readDone <- data
	}()
	body.StartAsync(nil).Wait()
	HandleErrorIfResponseNotStarted(connection, body, errors.New("500|"))
	body.CompleteAsync().Wait()
	_ = connection.Close()
	data := <-readDone
	if count := bytes.Count(data, []byte("HTTP/1.1 ")); count != 1 {
		t.Fatalf("response contains %d status lines: %q", count, data)
	}
}

func TestReadSectionAsyncCancellationDoesNotLeavePermanentReadState(t *testing.T) {
	for i := 0; i < 20; i++ {
		serverConn, clientConn := net.Pipe()
		connection := core.New[*HttpConnectionStream](serverConn)
		connection.ReadTimeout().Set(2 * time.Second)
		reader := core.New[*HttpStreamReader](connection, int64(1<<20))

		source := threading.NewCancellationTokenSource()
		task := reader.ReadSectionAsync(nil, 0, 1, source.Token())
		source.Cancel()
		if err := serverConn.Close(); err != nil {
			t.Fatal(err)
		}
		task.Wait()
		done := make(chan struct{})
		go func() {
			_ = reader.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("reader.Close() remained blocked after canceled ReadSectionAsync")
		}
		_ = clientConn.Close()
	}
}

func TestResponseWriteCompletesWhileWorkerBusy(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	blocker := threading.RunTask(func(...any) {
		close(started)
		<-release
	}, nil)
	<-started
	defer func() {
		close(release)
		blocker.Wait()
	}()

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	connection := core.New[*HttpConnectionStream](serverConn)
	options := core.New[*server.Options]()
	stream := core.New[*HttpResponseStream](connection, options)
	readDone := make(chan error, 1)
	go func() {
		data := make([]byte, 5)
		_, err := io.ReadFull(clientConn, data)
		if err == nil && !bytes.Equal(data, []byte("hello")) {
			err = errors.New("unexpected response bytes")
		}
		readDone <- err
	}()
	if err := stream.WriteAsync([]byte("hello"), nil).Result(); err != nil {
		t.Fatalf("WriteAsync() error = %v", err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
}

func TestClosedLifetimeCannotBeResurrected(t *testing.T) {
	reader := core.New[*HttpStreamReader]()
	source := threading.NewCancellationTokenSource()
	reader.SetLifetime(source)
	generation := reader.LifetimeGeneration()
	if !reader.LifetimeActive() {
		t.Fatal("newly installed lifetime is not active")
	}

	reader.CloseLifetime()
	if !source.Token().IsCancel() {
		t.Fatal("CloseLifetime() did not cancel the current request")
	}
	if reader.LifetimeActive() {
		t.Fatal("lifetime remained active after CloseLifetime()")
	}
	if reader.ResetLifetime() {
		t.Fatal("ResetLifetime() resurrected a closed connection")
	}

	late := threading.NewCancellationTokenSource()
	reader.SetLifetime(late)
	if !late.Token().IsCancel() {
		t.Fatal("SetLifetime() accepted a source on a closed connection")
	}
	reader.CancelLifetimeAt(generation)
}

func TestConnectionTimeoutPropertiesAreConcurrentSafe(t *testing.T) {
	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	connection := core.New[*HttpConnectionStream](serverConn)

	var wait sync.WaitGroup
	for i := 0; i < 16; i++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			for j := 0; j < 200; j++ {
				timeout := time.Duration((index+j)%10+1) * time.Millisecond
				connection.ReadTimeout().Set(timeout)
				_ = connection.ReadTimeout().Get()
				connection.WriteTimeout().Set(timeout)
				_ = connection.WriteTimeout().Get()
				connection.Timestamp().Set(time.Now())
				_ = connection.Timestamp().Get()
			}
		}(i)
	}
	wait.Wait()
	connection.ReadTimeout().Set(0)
	connection.WriteTimeout().Set(0)
}
