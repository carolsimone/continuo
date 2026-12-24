package telemetryport_test

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

// BenchmarkAcceptedSend measures one send of a running attempt, its metrics
// request and then its traces request as mask's telemetry process sends them,
// while the worker's watch holds 50 and 500 pods: the pod token's check, the
// pod's look-up and the decoding. No network is in it. A running attempt sends
// once a second. key-reads/op is what a send asks of the API server.
//
// Run it with:
//
//	go test ./adapters/telemetryport/ -run '^$' -bench AcceptedSend -benchmem -count 10
func BenchmarkAcceptedSend(b *testing.B) {
	bodies := map[string][]byte{}
	for path, file := range map[string]string{
		nodetelemetry.PortMetricsPath: "last-send-metrics.binpb", nodetelemetry.PortTracesPath: "last-send-traces.binpb",
	} {
		body, err := fs.ReadFile(os.DirFS("testdata"), file)
		require.NoError(b, err)
		bodies[path] = body
	}
	for _, pods := range []int{50, 500} {
		b.Run(fmt.Sprintf("pods=%d", pods), func(b *testing.B) {
			r := newRig(b, telemetrysends.Config{})
			for i := 2; i <= pods; i++ {
				r.addPod(b, fmt.Sprintf("job-%d", i), fmt.Sprintf("a-%d", i), corev1.PodRunning)
			}
			last := fmt.Sprintf("job-%d-x", pods)
			r.takes(b, last)
			bearer := "Bearer " + r.cluster.sign(b, tokenOf(last))
			port := telemetryport.Handler(r.service, slog.New(slog.DiscardHandler))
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
