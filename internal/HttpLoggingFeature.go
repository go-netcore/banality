// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import "time"
import (
	"github.com/go-netcore/abs/http/features"
	"github.com/go-netcore/core/logging"
)

const (
	__req string = "-> %s [%s] - %s%s - %s"
	__res string = "<- %s [%s] - %s%s - [%d] - %s %dms"
)

type HttpLoggingFeature struct {
	_logger logging.ILogger
}

func (t *HttpLoggingFeature) Ctor() {}

func (t *HttpLoggingFeature) Ctor_(logger logging.ILogger) { t._logger = logger }

func (t *HttpLoggingFeature) Request(r features.IHttpRequestFeature) {
	if t == nil || t._logger == nil || r == nil || r.Headers().Get() == nil {
		return
	}
	header := r.Headers().Get().Get("Content-Type")
	t._logger.Log(logging.INFORMATION, __req, r.Protocol().Get(), r.Method().Get(), r.Host().Get(), r.Path().Get(), header)
}

func (t *HttpLoggingFeature) Response(r features.IHttpRequestFeature, res features.IHttpResponseFeature) {
	if t == nil || t._logger == nil || r == nil || res == nil {
		return
	}
	interval := time.Now().Sub(r.Timestamp().Get()).Milliseconds()
	header := res.Headers().Get("Content-Type")
	path := ""
	if r.Url().Get() != nil {
		path = r.Url().Get().Path
	}
	t._logger.Log(logging.INFORMATION, __res, r.Protocol().Get(), r.Method().Get(), r.Host().Get(), path, res.StatusCode().Get(), header, interval)
}

func (t *HttpLoggingFeature) Log(level logging.LogLevel, format string, args ...any) {
	if t == nil || t._logger == nil {
		return
	}
	t._logger.Log(level, format, args...)
}
