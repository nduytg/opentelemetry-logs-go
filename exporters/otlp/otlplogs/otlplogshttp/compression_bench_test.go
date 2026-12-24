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

package otlplogshttp

import (
	"fmt"
	"io"
	"testing"

	"google.golang.org/protobuf/proto"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

// benchPayload marshals a representative OTLP logs batch of flow-like records.
func benchPayload(records int) []byte {
	logs := make([]*logspb.LogRecord, records)
	for i := range logs {
		logs[i] = &logspb.LogRecord{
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
	req := &collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: logs}},
		}},
	}
	body, err := proto.Marshal(req)
	if err != nil {
		panic(err)
	}
	return body
}

// BenchmarkCompression measures request build time (mostly compression) for
// none/gzip/zstd, reporting the compressed body size for each payload.
func BenchmarkCompression(b *testing.B) {
	for _, records := range []int{10, 100, 1000} {
		body := benchPayload(records)
		for _, tt := range []struct {
			name string
			opt  Option
		}{
			{name: "none", opt: WithCompression(NoCompression)},
			{name: "gzip", opt: WithCompression(GzipCompression)},
			{name: "zstd", opt: WithCompression(ZstdCompression)},
		} {
			b.Run(fmt.Sprintf("%s_%d_records", tt.name, records), func(b *testing.B) {
				client := NewClient(WithEndpoint("localhost:4318"), tt.opt)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					req, err := client.newRequest(body)
					if err != nil {
						b.Fatal(err)
					}
					rc := req.bodyReader()
					if _, err := io.Copy(io.Discard, rc); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				req, err := client.newRequest(body)
				if err != nil {
					b.Fatal(err)
				}
				out, err := io.ReadAll(req.bodyReader())
				if err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(len(body)), "in_bytes")
				b.ReportMetric(float64(len(out)), "out_bytes")
			})
		}
	}
}
