// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package banality

//***************************************************************************
//* Extension for DI and native HTTP.
//*
//* Create by 18lii 2025-4-22
//*
//* Version: 0.1.0
//*
//* Extension method 'AddDefaultServer' register the server component
//* to the DI container.
//***************************************************************************

import (
	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/banality/internal"
	"github.com/go-netcore/core"
	"github.com/go-netcore/ginject"
)

// AddDefaultServer register the default HTTP server component to the DI container;
//
// It's automatically called by the framework.
func AddDefaultServer(services ginject.IServiceCollection) {
	ginject.AddSingleton[*internal.FeaturesBuilder, *internal.FeaturesBuilder](services)
	services.TryAdd(core.TypeOf[server.IServer](), core.TypeOf[*Server](), ginject.Singleton)
	services.TryAdd(core.TypeOf[*server.Options](), core.TypeOf[*server.Options](), ginject.Singleton)
}
