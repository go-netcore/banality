// Copyright (c) 2025 18lii. All rights reserved. Use of this
// source code is governed by Apache-style license that can
// be found in the LICENSE file.

package internal

import (
	"io"
	"testing"

	"github.com/go-netcore/abs/http/features"
	abshttp2 "github.com/go-netcore/abs/http2"
)

func TestFeatureBuilderDetectsHttp2PriorKnowledge(t *testing.T) {
	builder := testBuilder(t)
	raw := abshttp2.ClientPreface + "settings-and-headers"
	request, connection, client := testRequestStream(t, raw)
	defer connection.Close()
	defer client.Close()

	reference := builder.GetFeatureReference()
	defer builder.Release(reference)
	if _, err := builder.Invoke(reference, request); err != nil {
		t.Fatalf("Invoke() error = %v", err)
	}

	feature := features.Get[features.IHttp2ConnectionFeature](reference.Collection())
	if feature == nil {
		t.Fatal("prior knowledge request did not create IHttp2ConnectionFeature")
	}
	if protocol := feature.NegotiatedProtocol(); protocol != "h2c" {
		t.Fatalf("negotiated protocol = %q, want h2c", protocol)
	}
	if reference.Cache.Req != nil {
		t.Fatal("prior knowledge request was incorrectly parsed as HTTP/1")
	}

	replayed := make([]byte, len(raw))
	if _, err := io.ReadFull(feature.Stream(), replayed); err != nil {
		t.Fatalf("read detached stream error = %v", err)
	}
	if string(replayed) != raw {
		t.Fatalf("detached stream = %q, want %q", replayed, raw)
	}
}

func TestFeatureBuilderDoesNotTreatInvalidPrefaceAsHttp2(t *testing.T) {
	builder := testBuilder(t)
	request, connection, client := testRequestStream(t, "PRI * HTTP/1.1\r\nHost: example.com\r\n\r\n")
	defer connection.Close()
	defer client.Close()

	reference := builder.GetFeatureReference()
	defer builder.Release(reference)
	if _, err := builder.Invoke(reference, request); err == nil {
		t.Fatal("invalid PRI request was accepted as h2c prior knowledge")
	}
	if feature := features.Get[features.IHttp2ConnectionFeature](reference.Collection()); feature != nil {
		t.Fatalf("invalid preface created HTTP/2 feature: %#v", feature)
	}
}
