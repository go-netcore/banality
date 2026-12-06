package internal

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/go-netcore/core"
)

func TestDetachForUpgradePreservesBufferedBytesAndBypassesRemain(t *testing.T) {
	request, connection, client := newUpgradeTestRequest(t, 4)
	defer request.Abort()
	defer connection.Close()
	defer client.Close()

	writeDone := make(chan error, 1)
	go func() {
		_, err := client.Write([]byte("ABCD"))
		writeDone <- err
	}()
	if _, err := request.R.Peek(4); err != nil {
		t.Fatalf("Peek() error = %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("client write error = %v", err)
	}
	if request.R.Buffered() != 4 {
		t.Fatalf("Buffered() = %d, want 4", request.R.Buffered())
	}

	prefix, detached, err := request.DetachForUpgrade()
	if err != nil {
		t.Fatalf("DetachForUpgrade() error = %v", err)
	}
	if string(prefix) != "ABCD" {
		t.Fatalf("prefix = %q, want ABCD", prefix)
	}
	if detached == nil {
		t.Fatal("DetachForUpgrade() returned nil connection")
	}
	if request.Readable() {
		t.Fatal("HTTP/1 request stream remained readable after detach")
	}
	if _, err := request.Read(make([]byte, 1)); err == nil {
		t.Fatal("detached HTTP/1 request stream accepted a read")
	}

	upgraded := core.New[*HttpUpgradeStream](prefix, detached)
	defer upgraded.Close()

	writeDone = make(chan error, 1)
	go func() {
		_, err := client.Write([]byte("EFGH"))
		writeDone <- err
	}()
	buffer := make([]byte, 8)
	if _, err := io.ReadFull(upgraded, buffer); err != nil {
		t.Fatalf("upgraded read error = %v", err)
	}
	if string(buffer) != "ABCDEFGH" {
		t.Fatalf("upgraded bytes = %q", buffer)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("client write error = %v", err)
	}
	if _, err := request.S.Read(make([]byte, 1)); !errors.Is(err, errStreamDetached) {
		t.Fatalf("HTTP/1 reader after detach error = %v, want errStreamDetached", err)
	}
}

func TestDetachForUpgradePreservesPendingReadByte(t *testing.T) {
	request, connection, client := newUpgradeTestRequest(t, 4)
	defer request.Abort()
	defer connection.Close()
	defer client.Close()

	readResult := request.S.ReadSectionAsync(nil, 0, 1, nil)
	writeDone := make(chan error, 1)
	go func() {
		_, err := client.Write([]byte("A"))
		writeDone <- err
	}()
	if err := readResult.Result(); err != nil {
		t.Fatalf("ReadSectionAsync() error = %v", err)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("client write error = %v", err)
	}

	prefix, detached, err := request.DetachForUpgrade()
	if err != nil {
		t.Fatalf("DetachForUpgrade() error = %v", err)
	}
	if string(prefix) != "A" {
		t.Fatalf("prefix = %q, want A", prefix)
	}
	upgraded := core.New[*HttpUpgradeStream](prefix, detached)
	defer upgraded.Close()

	writeDone = make(chan error, 1)
	go func() {
		_, err := client.Write([]byte("BCD"))
		writeDone <- err
	}()
	buffer := make([]byte, 4)
	if _, err := io.ReadFull(upgraded, buffer); err != nil {
		t.Fatalf("upgraded read error = %v", err)
	}
	if string(buffer) != "ABCD" {
		t.Fatalf("upgraded bytes = %q", buffer)
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("client write error = %v", err)
	}
}

func newUpgradeTestRequest(t *testing.T, remain int64) (*HttpRequestStream, *HttpConnectionStream, net.Conn) {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	connection := core.New[*HttpConnectionStream](serverConn)
	connection.ReadTimeout().Set(2 * time.Second)
	connection.WriteTimeout().Set(2 * time.Second)
	reader := core.New[*HttpStreamReader](connection, remain)
	request := core.New[*HttpRequestStream](reader, 10, remain)
	return request, connection, clientConn
}
