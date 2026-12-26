package telemetryport_test

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

// BenchmarkAcceptedSend measures one send of a running attempt, its metrics
// request and then its traces request with 20 queries, about as many as a short
// dbt node sends in all, while the worker follows 50 and 500 attempts: the pod
// token's check, the pod's look-up, the decoding and what the worker keeps of
// the attempt. No network is in it. A running attempt sends once a second.
// key-reads/op is what a send asks of the API server.
//
// Run it with:
//
//	go test ./adapters/telemetryport/ -run '^$' -bench AcceptedSend -benchmem -count 10
func BenchmarkAcceptedSend(b *testing.B) {
	spans := []*tracepb.Span{ran(time.Minute)}
	for i := range 20 {
		query := inserted()
		query.SpanId = fmt.Appendf(nil, "query%03d", i)
		spans = append(spans, query)
	}
	bodies := map[string][]byte{}
	for path, message := range map[string]proto.Message{
		nodetelemetry.PortMetricsPath: spent(time.Minute, 100<<20), nodetelemetry.PortTracesPath: trace(spans...),
	} {
		body, err := proto.Marshal(message)
		require.NoError(b, err)
		bodies[path] = body
	}
	for _, pods := range []int{50, 500} {
		b.Run(fmt.Sprintf("pods=%d", pods), func(b *testing.B) {
			r := newRig(b, telemetrysends.Config{})
			for i := 2; i <= pods; i++ {
				r.addJob(b, fmt.Sprintf("job-%d", i), fmt.Sprintf("a-%d", i), corev1.PodRunning)
			}
			r.follow(b)
			last := fmt.Sprintf("job-%d-x", pods)
			r.takes(b, last)
			bearer := "Bearer " + r.cluster.sign(b, tokenOf(last))
			port := telemetryport.Handler(r.port, slog.New(slog.DiscardHandler))
			before := r.cluster.readCount()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for _, path := range []string{nodetelemetry.PortMetricsPath, nodetelemetry.PortTracesPath} {
					request := httptest.NewRequest(http.MethodPost, path, io.NopCloser(bytes.NewReader(bodies[path])))
					request.Header.Set("Content-Type", nodetelemetry.PortContentType)
					request.Header.Set("Authorization", bearer)
					answer := httptest.NewRecorder()
					port.ServeHTTP(answer, request)
					if answer.Code != http.StatusOK {
						b.Fatalf("%s: %d %s", path, answer.Code, answer.Body)
					}
				}
			}
			b.ReportMetric(float64(r.cluster.readCount()-before)/float64(b.N), "key-reads/op")
		})
	}
}
