// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/collection"
)

type AddressString = server.AddressString
type IServerAddressesFeature = server.IServerAddressesFeature

// ServerAddressesFeature 服务器地址特征数据类
type ServerAddressesFeature struct {
	_addresses         collection.IList[AddressString]
	_preferHostingUrls bool
}

func (t *ServerAddressesFeature) Ctor() {
	t._addresses = &collection.List[AddressString]{}
}

func (t *ServerAddressesFeature) Ctor_(addresses []string) {
	temp := make([]server.AddressString, 0)
	for _, v := range addresses {
		temp = append(temp, server.AddressString(v))
	}
	list := &collection.List[AddressString]{}
	list.CtorSlice(temp...)
	t._addresses = list
}

// Addresses 只读属性，服务器地址集合
func (t *ServerAddressesFeature) Addresses() collection.IList[AddressString] {
	return t._addresses
}
func (t *ServerAddressesFeature) PreferHostingUrls() core.Property[bool] {
	return core.PropertyFactory(func() bool {
		return t._preferHostingUrls
	}, func(s bool) {
		t._preferHostingUrls = s
	})
}
