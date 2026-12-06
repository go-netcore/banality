// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"crypto/tls"
	"errors"
	"fmt"
)
import (
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
)

type IServerCertificateFeature = server.IServerCertificateFeature

type ServerCertificateFeature struct {
	_cert   string
	_key    string
	_protos []string
	_hello  chan *tls.ClientHelloInfo
}

func (t *ServerCertificateFeature) Ctor() {
	t._cert = ""
	t._key = ""
	t._protos = nil
	t._hello = nil
}

func (t *ServerCertificateFeature) Ctor_(cert string, key string) {
	t.Ctor()
	t._cert = cert
	t._key = key
}

func (t *ServerCertificateFeature) CertFile() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._cert
	}, func(s string) {
		t._cert = s
	})
}

func (t *ServerCertificateFeature) KeyFile() core.Property[string] {
	return core.PropertyFactory(func() string {
		return t._key
	}, func(s string) {
		t._key = s
	})
}

func (t *ServerCertificateFeature) Protocols() core.Property[[]string] {
	return core.PropertyFactory(func() []string {
		return t._protos
	}, func(s []string) {
		t._protos = s
	})
}
func (t *ServerCertificateFeature) GetTlsConfig(handler func(info *tls.ClientHelloInfo) (*tls.Config, error)) (*tls.Config, error) {
	if t == nil || t._cert == "" || t._key == "" {
		return nil, errors.New("cert file or key file is empty")
	}
	// for _, protocol := range t._protos {
	// 	if strings.EqualFold(strings.TrimSpace(protocol), "h2") {
	// 		return nil, fmt.Errorf("TLS ALPN protocol %q is not supported; banality only supports HTTP/1.x", protocol)
	// 	}
	// }
	cert, err := tls.LoadX509KeyPair(t._cert, t._key)
	if err != nil {
		return nil, fmt.Errorf("load tls certificate: %w", err)
	}
	config := &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   append([]string(nil), t._protos...),
	}
	if handler != nil {
		config.GetConfigForClient = handler
	}
	return config, nil
}
