// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import "crypto/tls"

type Http2HelloFeature struct {
	_hello		*tls.ClientHelloInfo
}


func (t *Http2HelloFeature) Ctor() {}

func (t *Http2HelloFeature) Ctor_(hello *tls.ClientHelloInfo) {
	t._hello = hello
}

func (t *Http2HelloFeature) Get() *tls.ClientHelloInfo {
	return t._hello
}