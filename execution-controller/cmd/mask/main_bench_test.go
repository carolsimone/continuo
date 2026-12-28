package main

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// BenchmarkMaskRun runs the built program around a command, as a Job's
// container does, and the command alone ("plain") beside it: one that ends at
// once ("start", what mask adds to a container), and one that prints 100,000
// dbt-like lines, each with a write of its own, as a program that flushes
// every line does ("lines"). The others write the file of a runtime into the
// telemetry folder: a recorded log of dbt ("log"), one of 10 MiB, the size at
// which dbt starts a new file ("full-log"), recorded spans of the Python runtime
// ("spans"), and its spans of 1,000 and of 10,000 queries, two for each query
// ("spans-1k" and "spans-10k"). "pod-token" is mask in a pod with a pod token, the main container
// of a task's Job, and "telemetry" the same with the telemetry process, which
// reads that file in its last send, and a port that takes every send. Run it on
// Linux, where Job pods run:
//
//	cd execution-controller && go test ./cmd/mask -run '^$' -bench 'BenchmarkMask(Run|Install)' -count 10 -benchmem
func BenchmarkMaskRun(b *testing.B) {
	printed := filepath.Join(b.TempDir(), "printed.txt")
	var lines strings.Builder
	for i := range 100_000 {
		fmt.Fprintf(&lines, "10:02:%02d  %d of 500 START sql table model analytics.fct_orders_%d ............ [RUN]\n", i%60, i%500, i)
	}
	if err := os.WriteFile(printed, []byte(lines.String()), 0o600); err != nil {
		b.Fatal(err)
	}
	log, err := os.ReadFile(filepath.Join("testdata", "dbt-logs", "postgres", "dbt.log"))
	if err != nil {
		b.Fatal(err)
	}
	spans, err := os.ReadFile(filepath.Join("testdata", "python-spans", "postgres", spansFile))
	if err != nil {
		b.Fatal(err)
	}
	spansOf := func(queries int) []byte {
		var text []byte
		for i := range queries {
			sent := uint64(time.Now().Add(time.Duration(i) * 10 * ms).UnixNano()) //nolint:gosec // G115: a time of today
			query := querySpan("INSERT analytics.orders", sent, sent+uint64(5*ms), rows(1000))
			text = append(text, spanLine(b, sentSpan(query))...)
			text = append(text, spanLine(b, query)...)
		}
		return text
	}
	files := b.TempDir()
	write := func(name, target string, text []byte) []string {
		file := filepath.Join(files, name)
		if err := os.WriteFile(file, text, 0o600); err != nil { //nolint:gosec // G703: a file in the benchmark's own folder
			b.Fatal(err)
		}
		return []string{"cp", file, filepath.Join(telemetryForTest, target)}
	}
	for _, c := range []struct {
		name    string
		command []string
		bytes   int
	}{
		{"start", []string{"true"}, 0},
		{"lines", []string{"grep", "--line-buffered", "", printed}, lines.Len()},
		{"log", write("log", "dbt.log", log), 0},
		{"full-log", write("full-log", "dbt.log", bytes.Repeat(log, 10<<20/len(log))), 0},
		{"spans", write("spans", spansFile, spans), 0},
		{"spans-1k", write("spans-1k", spansFile, spansOf(1000)), 0},
		{"spans-10k", write("spans-10k", spansFile, spansOf(10_000)), 0},
	} {
		masked := append([]string{maskBinary, "--"}, c.command...)
		b.Run(c.name+"/plain", func(b *testing.B) { benchmarkCommand(b, newPod(b), nil, c.bytes, c.command...) })
		b.Run(c.name+"/masked", func(b *testing.B) { benchmarkCommand(b, newPod(b), nil, c.bytes, masked...) })
		b.Run(c.name+"/pod-token", func(b *testing.B) {
			p := newPod(b)
			p.writeToken(podToken("one"))
			benchmarkCommand(b, p, nil, c.bytes, masked...)
		})
		b.Run(c.name+"/telemetry", func(b *testing.B) {
			port := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			defer port.Close()
			p := newPod(b)
			p.writeToken(podToken("one"))
			p.writeCounters(cgroupForTest, time.Second, 2<<20, 1<<20)
			benchmarkCommand(b, p, []string{recipe.TelemetryURLEnv + "=" + port.URL, recipe.TelemetryFolderEnv + "=" + telemetryForTest}, c.bytes, masked...)
		})
	}
}

// BenchmarkMaskInstall copies the program into a folder, as the mask-setup
// step of every pod does: its time follows the program's size.
func BenchmarkMaskInstall(b *testing.B) {
	benchmarkCommand(b, newPod(b), nil, 0, maskBinary, "install", b.TempDir())
}

// printedBytes counts what a command prints. It is no file, so the command
// writes into a pipe, as a container's output does.
type printedBytes int

func (n *printedBytes) Write(p []byte) (int, error) {
	*n += printedBytes(len(p))
	return len(p), nil
}

// telemetryForTest is the telemetry folder in the pod of a benchmark.
const telemetryForTest = "telemetry"

// benchmarkCommand runs command in the pod p once per iteration, with env
// added to its environment, and requires it to print the given number of bytes.
// The telemetry folder is empty then, as it is in a new pod.
func benchmarkCommand(b *testing.B, p *pod, env []string, bytes int, command ...string) {
	b.Helper()
	b.SetBytes(int64(bytes))
	folder := filepath.Join(p.dir, telemetryForTest)
	for b.Loop() {
		b.StopTimer()
		if err := errors.Join(os.RemoveAll(folder), os.Mkdir(folder, 0o700)); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		var printed printedBytes
		cmd := exec.Command(command[0], command[1:]...) //nolint:gosec // G204: the program the test built, or a command of the benchmark
		cmd.Dir, cmd.Env, cmd.Stdout = p.dir, append(os.Environ(), env...), &printed
		if err := cmd.Run(); err != nil {
			b.Fatal(err)
		}
		if int(printed) != bytes {
			b.Fatalf("%v printed %d bytes, not %d", command, printed, bytes)
		}
	}
}
