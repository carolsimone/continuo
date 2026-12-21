package stage_test

import (
	"context"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/stage"
)

// The benchmarks of the stage-in step time one step that stages the parse
// cache of the worker benchmark's big project (W4), 48 MiB, over real TCP on
// loopback, from a file port in memory: one that is open when the step starts,
// and one that opens 500 ms later, as the network of a new pod blocks its
// first connections until it knows the pod's address (0.54 s after the first
// container's start on Kubernetes 1.35).
//
// Run them with:
//
//	cd worker && go test ./adapters/stage/ -run '^$' -bench . -benchtime 3x -count 10 -benchmem

const benchParseCacheBytes = 48 << 20

// benchPort serves the parse cache on addr from after on, until the returned
// function is called.
func benchPort(b *testing.B, addr string, after time.Duration) func() {
	b.Helper()
	cache := make([]byte, benchParseCacheBytes)
	srv := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(cache) })}
	listen := func() {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			b.Errorf("open the file port: %v", err)
			return
		}
		go func() { _ = srv.Serve(l) }()
	}
	if after == 0 {
		listen()
	} else {
		time.AfterFunc(after, listen)
	}
	return func() { _ = srv.Close() }
}

func benchmarkStageIn(b *testing.B, after time.Duration) {
	client := stage.NewClient(stage.DefaultTiming, (&net.Dialer{}).DialContext)
	place := filepath.Join(b.TempDir(), "partial_parse.msgpack")
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		addr := closedPort(b)
		b.Setenv(stage.Env, stage.Encode([]stage.File{{ID: "parse-cache", URL: "http://" + addr + "/files/cache", Path: place}}))
		b.StartTimer()
		closePort := benchPort(b, addr, after)
		if err := client.In(context.Background(), io.Discard); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		closePort()
		b.StartTimer()
	}
}

func BenchmarkStageInFromAnOpenPort(b *testing.B) { benchmarkStageIn(b, 0) }

func BenchmarkStageInFromAPortThatOpensAfter500ms(b *testing.B) {
	benchmarkStageIn(b, 500*time.Millisecond)
}

// closedPort returns an address on loopback where nothing listens, so a
// connection to it fails at once. Its port lies below the ports a system gives
// out by itself (from 32768 on Linux, from 49152 on macOS), so no other program
// is given it before a test listens there. A program that listens on every
// address of the machine may hold a port that a test can still listen on, so
// the port is one where a connection fails too.
func closedPort(tb testing.TB) string {
	tb.Helper()
	for range 100 {
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(20000+rand.IntN(10000))) //nolint:gosec // G404: a port to try, no secret
		if conn, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
			_ = conn.Close()
			continue
		}
		if l, err := net.Listen("tcp", addr); err == nil {
			if err := l.Close(); err != nil {
				tb.Fatal(err)
			}
			return addr
		}
	}
	tb.Fatal("found no free port between 20000 and 29999")
	return ""
}
