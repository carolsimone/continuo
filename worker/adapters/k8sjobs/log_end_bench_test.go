package k8sjobs_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/liveoutput"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/require"
)

// BenchmarkALogToItsEnd measures how the full log's pass and the live output take
// one container's log from its first byte to its end: the container starts,
// the service follows its log, the container ends, and the service calls the
// full log complete or sends the container's end. The log is a small node's 20 KiB
// or 10 MiB, the most Kubernetes keeps in a log's newest file, in lines of
// 100 bytes. An HTTP server on the machine plays the API server's log
// endpoint; what the services write goes nowhere. It reports the log requests
// and the log bytes one op takes from the API server (requests/op,
// log-bytes/op). Run it with
//
//	go test -run '^$' -bench ALogToItsEnd -count 10 -benchmem ./adapters/k8sjobs/
func BenchmarkALogToItsEnd(b *testing.B) {
	quiet := slog.New(slog.DiscardHandler)
	services := map[string]func(*k8sjobs.Jobs) logTaker{
		"full log": func(j *k8sjobs.Jobs) logTaker {
			return fullLog{bucketlogs.New(bucketlogs.Config{}, j, nowhere{}, nowhere{}, nowhere{}, quiet)}
		},
		"live output": func(j *k8sjobs.Jobs) logTaker {
			sender := endsOnly{ends: make(chan struct{}, 1)}
			return liveOutput{liveoutput.New(liveoutput.Config{}, j, sender, quiet), sender}
		},
	}
	for service, open := range services {
		for name, size := range map[string]int{"20KiB": 20 << 10, "10MiB": 10 << 20} {
			b.Run(service+"/"+name, func(b *testing.B) {
				line := append(bytes.Repeat([]byte("x"), 99), '\n')
				log := bytes.Repeat(line, size/len(line))
				var requests, served atomic.Int64
				followed := make(chan struct{}, 1)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					if r.URL.Query().Get("follow") == "true" {
						followed <- struct{}{}
					}
					n, _ := w.Write(log)
					served.Add(int64(n))
				}))
				defer srv.Close()
				// No rate limit, so the time is the reads'.
				cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL, QPS: -1})
				require.NoError(b, err)
				s := open(k8sjobs.New(cs, goldenSettings(b)))
				b.SetBytes(int64(len(log)))
				ctx, cancel := context.WithTimeout(b.Context(), 10*time.Minute)
				defer cancel()
				b.ResetTimer()
				for i := range b.N {
					att := fmt.Sprintf("a-%d", i)
					s.seen(ctx, att, false)
					select {
					case <-followed:
					case <-ctx.Done():
						b.Fatal("the service did not follow the log before the benchmark's deadline")
					}
					s.seen(ctx, att, true)
					s.wait(ctx, b, att)
				}
				b.StopTimer()
				b.ReportMetric(float64(requests.Load())/float64(b.N), "requests/op")
				b.ReportMetric(float64(served.Load())/float64(b.N), "log-bytes/op")
			})
		}
	}
}

// logTaker is a service that takes the log of an attempt's container: seen
// hands it a read of the attempt's Job, and wait returns once it took the
// whole log.
type logTaker interface {
	seen(ctx context.Context, att string, ended bool)
	wait(ctx context.Context, b *testing.B, att string)
}

func observed(ended bool) attempt.Observation {
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	main := attempt.Container{Name: "dbt-job", StartedAt: &at}
	if ended {
		main.Terminated, main.FinishedAt = true, &at
	}
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Name: "job-1-x", Main: main}}}
}

type fullLog struct{ s *bucketlogs.Service }

func (c fullLog) seen(ctx context.Context, att string, ended bool) {
	c.s.Seen(ctx, att, "job-1", observed(ended))
}

func (c fullLog) wait(ctx context.Context, b *testing.B, att string) {
	require.True(b, c.s.Copied(ctx, att, "dbt-job").Complete)
	c.s.Release(att)
}

type liveOutput struct {
	s      *liveoutput.Service
	sender endsOnly
}

func (l liveOutput) seen(ctx context.Context, att string, ended bool) {
	l.s.Seen(ctx, att, observed(ended))
}

func (l liveOutput) wait(ctx context.Context, b *testing.B, att string) {
	select {
	case <-l.sender.ends:
	case <-ctx.Done():
		b.Fatal("the container's end was not sent before the benchmark's deadline")
	}
	l.s.Release(att)
}

// endsOnly takes every Output call, drops its output and tells each end.
type endsOnly struct{ ends chan struct{} }

func (e endsOnly) OpenOutput(context.Context, string, string, time.Time) (ports.OutputCall, ports.OutputOpened, error) {
	return e, ports.OutputOpened{}, nil
}
func (endsOnly) Send(uint64, []byte) error { return nil }
func (e endsOnly) End(protocol.OutputEnd) error {
	e.ends <- struct{}{}
	return nil
}
func (endsOnly) Close() {}

// nowhere is a customer's bucket and a folder of logs that take every write
// and keep nothing.
type nowhere struct{}

func (nowhere) Location(key string) string                                  { return "s3://nowhere/" + key }
func (nowhere) KeyOf(string) (string, bool)                                 { return "", false }
func (nowhere) OpenUpload(context.Context, string) (ports.LogUpload, error) { return dropped{}, nil }
func (nowhere) Read(context.Context, string) (io.ReadCloser, error)         { return nil, ports.ErrLogNotFound }
func (nowhere) Check(context.Context) error                                 { return nil }
func (nowhere) Create(string) (ports.SpoolFile, error)                      { return dropped{}, nil }
func (nowhere) Open(string) (io.ReadCloser, error)                          { return nil, ports.ErrLogNotFound }
func (nowhere) Remove(string) error                                         { return nil }
func (nowhere) Complete() ([]string, error)                                 { return nil, nil }

// dropped is an upload and a copy in nowhere.
type dropped struct{}

func (dropped) Write(p []byte) (int, error) { return len(p), nil }
func (dropped) Close() error                { return nil }
func (dropped) Abort() error                { return nil }
func (dropped) Complete() error             { return nil }
func (dropped) Discard() error              { return nil }
