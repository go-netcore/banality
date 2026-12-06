package internal

import (
	"crypto/tls"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-netcore/core"

	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/abs/http2"
	"github.com/go-netcore/core/threading"
)

func TestTLSALPNSplitsHTTP2AndHTTP1(t *testing.T) {
	tests := []struct {
		name       string
		nextProtos []string
		protocol   string
		http2      bool
	}{
		{name: "h2", nextProtos: []string{"h2"}, protocol: "h2", http2: true},
		{name: "http11", nextProtos: []string{"http/1.1"}, protocol: "http/1.1"},
		{name: "no alpn", nextProtos: nil, protocol: ""},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			certFile, keyFile := writeTestCertificate(t)
			certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
			if err != nil {
				t.Fatalf("LoadX509KeyPair() error = %v", err)
			}
			serverTLS, clientTLS := newTLSConnectionPair(t, certificate, test.nextProtos)
			connection := core.New[*HttpConnectionStream](serverTLS)
			reader := core.New[*HttpStreamReader](connection, int64(1<<20))
			reader.SetLifetime(threading.NewCancellationTokenSource())
			request := core.New[*HttpRequestStream](reader, 100, int64(1<<20))
			builder := testBuilder(t)
			reference := builder.GetFeatureReference()
			defer builder.Release(reference)
			defer func() {
				request.Abort()
				// 直接关闭底层管道，避免测试清理阶段等待对端读取 TLS close_notify。
				_ = clientTLS.NetConn().Close()
				_ = serverTLS.NetConn().Close()
			}()

			clientResult := make(chan error, 1)
			go func() {
				if err := clientTLS.Handshake(); err != nil {
					clientResult <- err
					return
				}
				if test.http2 {
					_, err := io.WriteString(clientTLS, http2.ClientPreface)
					clientResult <- err
					return
				}
				_, err := io.WriteString(clientTLS, "GET /tls HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n")
				clientResult <- err
			}()

			if _, err := builder.Invoke(reference, request); err != nil {
				t.Fatalf("Invoke() error = %v", err)
			}
			h2Feature := features.Get[features.IHttp2ConnectionFeature](reference.Collection())
			if test.http2 {
				if h2Feature == nil {
					t.Fatal("HTTP/2 ALPN did not create IHttp2ConnectionFeature")
				}
				if got := h2Feature.NegotiatedProtocol(); got != "h2" {
					t.Fatalf("NegotiatedProtocol() = %q, want h2", got)
				}
				if reference.Cache.Req != nil {
					t.Fatal("HTTP/2 ALPN unexpectedly entered HTTP/1 request parsing")
				}
			} else {
				if h2Feature != nil {
					t.Fatalf("non-h2 ALPN created HTTP/2 feature: %#v", h2Feature)
				}
				if reference.Cache.Req == nil {
					t.Fatal("non-h2 ALPN did not fall back to HTTP/1 request parsing")
				}
				if got := reference.Cache.Req.Protocol().Get(); got != "HTTP/1.1" {
					t.Fatalf("HTTP/1 protocol = %q", got)
				}
				if got := reference.Cache.Req.Path().Get(); !strings.HasPrefix(got, "/tls") {
					t.Fatalf("HTTP/1 path = %q", got)
				}
			}

			if !test.http2 {
				select {
				case err := <-clientResult:
					if err != nil {
						t.Fatalf("TLS client error = %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("TLS client did not complete handshake/write")
				}
			}
		})
	}
}

func newTLSConnectionPair(t *testing.T, certificate tls.Certificate, clientProtos []string) (*tls.Conn, *tls.Conn) {
	t.Helper()
	serverRaw, clientRaw := net.Pipe()
	serverTLS := tls.Server(serverRaw, &tls.Config{
		Certificates: []tls.Certificate{certificate},
		NextProtos:   []string{"h2", "http/1.1"},
		MinVersion:   tls.VersionTLS12,
	})
	clientTLS := tls.Client(clientRaw, &tls.Config{
		InsecureSkipVerify: true, // 测试使用临时自签证书
		NextProtos:         clientProtos,
		MinVersion:         tls.VersionTLS12,
	})
	return serverTLS, clientTLS
}
