// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import "crypto/tls"
import "github.com/go-netcore/core"

type HttpsConnectionFeature struct {
	_clientCertificate []tls.Certificate
}

func (t *HttpsConnectionFeature) ClientCertificates() core.Property[[]tls.Certificate] {
	return core.PropertyFactory(func() []tls.Certificate {
		return t._clientCertificate
	}, func(s []tls.Certificate) {
		t._clientCertificate = s
	})
}
