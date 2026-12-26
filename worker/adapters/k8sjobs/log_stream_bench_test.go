package k8sjobs_test

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/require"
)

// BenchmarkFollowLog measures one follow of a container's log from its first
// byte to its end, of a small node's 20 KiB and of a loud one's 20 MiB, in
// lines of 100 bytes, 32 KiB a read as the services read it. An HTTP server
// on the machine plays the API server's log endpoint. Run it with
//
//	go test -run '^$' -bench FollowLog -count 10 -benchmem ./adapters/k8sjobs/
func BenchmarkFollowLog(b *testing.B) {
	for name, size := range map[string]int{"20KiB": 20 << 10, "20MiB": 20 << 20} {
		b.Run(name, func(b *testing.B) {
			line := append(bytes.Repeat([]byte("x"), 99), '\n')
			log := bytes.Repeat(line, size/len(line))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(log)
			}))
			defer srv.Close()
			// No rate limit, so the time is the read's.
			cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL, QPS: -1})
			require.NoError(b, err)
			jobs := k8sjobs.New(cs, goldenSettings(b))
			buf := make([]byte, 32<<10)
			b.SetBytes(int64(len(log)))
			b.ResetTimer()
			for range b.N {
				stream, err := jobs.FollowLog(b.Context(), "job-1-x", "dbt-job")
				require.NoError(b, err)
				read := 0
				for err == nil {
					var n int
					n, err = stream.Read(buf)
					read += n
				}
				require.ErrorIs(b, err, io.EOF)
				require.Equal(b, len(log), read)
				require.NoError(b, stream.Close())
			}
		})
	}
}
