/*
Copyright Agoda Services Co.,Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package otlplogshttp_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/agoda-com/opentelemetry-logs-go/exporters/otlp/otlplogs/otlplogshttp"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

// flowLogs builds an OTLP payload resembling a batch of network-flow log records.
func flowLogs(n int) []*logspb.ResourceLogs {
	records := make([]*logspb.LogRecord, n)
	for i := range records {
		records[i] = &logspb.LogRecord{
			TimeUnixNano: uint64(i) + 1,
			SeverityText: "INFO",
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{
				StringValue: fmt.Sprintf(`{"src_ip":"10.0.%d.%d","dst_ip":"192.168.0.%d","bytes":%d,"packets":%d}`, i%256, i%16, i%254, 1024+i*7, 10+i),
			}},
			Attributes: []*commonpb.KeyValue{
				{Key: "src_ip", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("10.0.%d.%d", i%256, i%16)}}},
				{Key: "dst_ip", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprintf("192.168.0.%d", i%254)}}},
				{Key: "bytes", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(1024 + i*7)}}},
				{Key: "interface", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "eth0"}}},
				{Key: "direction", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "egress"}}},
			},
		}
	}
	return []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}},
	}}
}

// captureServer records the last request body and Content-Encoding it received.
func captureServer(t *testing.T) (*httptest.Server, *string, *[]byte) {
	t.Helper()
	encoding := ""
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		encoding = r.Header.Get("Content-Encoding")
		body = b
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, &encoding, &body
}

// clientOptions prepends the capture-server endpoint to the test options.
func clientOptions(srv *httptest.Server, opts ...otlplogshttp.Option) []otlplogshttp.Option {
	return append([]otlplogshttp.Option{
		otlplogshttp.WithEndpoint(srv.Listener.Addr().String()),
		otlplogshttp.WithInsecure(),
	}, opts...)
}

// decode decompresses the request body and unmarshals the OTLP payload.
func decode(t *testing.T, encoding string, body []byte) *collogspb.ExportLogsServiceRequest {
	t.Helper()
	var raw []byte
	var err error
	switch encoding {
	case "":
		raw = body
	case "gzip":
		var zr *gzip.Reader
		zr, err = gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatalf("gzip.NewReader: %v", err)
		}
		raw, err = io.ReadAll(zr)
	case "zstd":
		var zr *zstd.Decoder
		zr, err = zstd.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatalf("zstd.NewReader: %v", err)
		}
		defer zr.Close()
		raw, err = io.ReadAll(zr)
	default:
		t.Fatalf("unexpected Content-Encoding: %q", encoding)
	}
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	var req collogspb.ExportLogsServiceRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		t.Fatalf("proto.Unmarshal: %v", err)
	}
	return &req
}

func TestUploadLogsCompressionRoundTrip(t *testing.T) {
	tests := []struct {
		name     string
		opts     []otlplogshttp.Option
		expected string
	}{
		{
			name:     "NoCompression sends uncompressed",
			opts:     []otlplogshttp.Option{otlplogshttp.WithCompression(otlplogshttp.NoCompression)},
			expected: "",
		},
		{
			name:     "GzipCompression regression",
			opts:     []otlplogshttp.Option{otlplogshttp.WithCompression(otlplogshttp.GzipCompression)},
			expected: "gzip",
		},
		{
			name:     "ZstdCompression round trip",
			opts:     []otlplogshttp.Option{otlplogshttp.WithCompression(otlplogshttp.ZstdCompression)},
			expected: "zstd",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, encoding, body := captureServer(t)
			client := otlplogshttp.NewClient(clientOptions(srv, tt.opts...)...)

			if err := client.UploadLogs(context.Background(), flowLogs(10)); err != nil {
				t.Fatalf("UploadLogs: %v", err)
			}

			if *encoding != tt.expected {
				t.Errorf("Content-Encoding = %q, want %q", *encoding, tt.expected)
			}

			got := decode(t, *encoding, *body)
			rl := got.GetResourceLogs()
			if len(rl) != 1 {
				t.Fatalf("ResourceLogs count = %d, want 1", len(rl))
			}
			records := rl[0].GetScopeLogs()[0].GetLogRecords()
			if len(records) != 10 {
				t.Fatalf("LogRecords count = %d, want 10", len(records))
			}
			wantBody := `{"src_ip":"10.0.0.0","dst_ip":"192.168.0.0","bytes":1024,"packets":10}`
			if got := records[0].GetBody().GetStringValue(); got != wantBody {
				t.Errorf("record 0 body = %q, want %q", got, wantBody)
			}
		})
	}
}

func TestUploadLogsEnvCompression(t *testing.T) {
	tests := []struct {
		name     string
		env      map[string]string
		expected string
	}{
		{
			name:     "signal specific zstd",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_LOGS_COMPRESSION": "zstd"},
			expected: "zstd",
		},
		{
			name:     "generic zstd",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_COMPRESSION": "zstd"},
			expected: "zstd",
		},
		{
			name: "signal specific overrides generic",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_COMPRESSION":      "zstd",
				"OTEL_EXPORTER_OTLP_LOGS_COMPRESSION": "gzip",
			},
			expected: "gzip",
		},
		{
			name: "generic gzip overridden by signal specific zstd",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_COMPRESSION":      "gzip",
				"OTEL_EXPORTER_OTLP_LOGS_COMPRESSION": "zstd",
			},
			expected: "zstd",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			srv, encoding, body := captureServer(t)
			client := otlplogshttp.NewClient(clientOptions(srv)...)

			if err := client.UploadLogs(context.Background(), flowLogs(5)); err != nil {
				t.Fatalf("UploadLogs: %v", err)
			}

			if *encoding != tt.expected {
				t.Errorf("Content-Encoding = %q, want %q", *encoding, tt.expected)
			}
			got := decode(t, *encoding, *body)
			if n := len(got.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()); n != 5 {
				t.Errorf("LogRecords count = %d, want 5", n)
			}
		})
	}
}
