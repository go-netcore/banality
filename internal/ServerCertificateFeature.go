// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"crypto/tls"
	"errors"
)
import (
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
)

type IServerCertificateFeature = server.IServerCertificateFeature

type ServerCertificateFeature struct {
	_cert 	string
	_key  	string
	_protos []string
	_hello	chan *tls.ClientHelloInfo
}

func (t *ServerCertificateFeature) Ctor() {}

func (t *ServerCertificateFeature) Ctor_(cert string, key string) {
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
	if t._cert != "" && t._key != "" {
		cert, err := tls.LoadX509KeyPair(t._cert, t._key)
		if err != nil {
			panic("tls certificate error: " + err.Error())
		}
		return &tls.Config{
			Certificates: []tls.Certificate{ cert },
			GetConfigForClient: handler,
		}, nil
	}
	return nil , errors.New("cert file or key file is empty")
}

