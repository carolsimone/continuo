package main

import (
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
// every line does ("lines"). "pod-token" is mask in a pod with a pod token, the
// main container of a task's Job, and "telemetry" the same with the telemetry
// process and a port that takes every send. Run it on Linux, where Job pods
// run:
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
	for _, c := range []struct {
		name    string
		command []string
		bytes   int
	}{
		{"start", []string{"true"}, 0},
		{"lines", []string{"grep", "--line-buffered", "", printed}, lines.Len()},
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
			benchmarkCommand(b, p, []string{recipe.TelemetryURLEnv + "=" + port.URL}, c.bytes, masked...)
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

// benchmarkCommand runs command in the pod p once per iteration, with env
// added to its environment, and requires it to print the given number of bytes.
func benchmarkCommand(b *testing.B, p *pod, env []string, bytes int, command ...string) {
	b.Helper()
	b.SetBytes(int64(bytes))
	for b.Loop() {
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
