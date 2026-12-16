package attempts_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/attempts"
)

// BenchmarkFinish_ASucceededAttempt times the end of one attempt whose main
// container printed a log of about 1 MiB and exited 0, and
// BenchmarkFinish_AFailedAttempt one whose container printed a run of 10,000
// table rows and an error line, about 1 MiB too, and exited 1: from the read
// that shows the container ended until the owner hands the connector the
// attempt's exit record. It covers reading the log, handing over what the
// worker keeps of it, and sealing the record, with the fakes of these tests.
//
// Run from worker:
//
//	go test -run '^$' -bench 'BenchmarkFinish_' -benchmem -count 10 ./service/attempts/
func BenchmarkFinish_ASucceededAttempt(b *testing.B) {
	benchFinish(b, 0, strings.Repeat("12:00:01  1 of 1 OK created sql table model sales.fct_orders ......... [SELECT 1 in 0.05s]\n", 11000))
}

func BenchmarkFinish_AFailedAttempt(b *testing.B) {
	var rows strings.Builder
	for i := range 10000 {
		fmt.Fprintf(&rows, "| %d | customer%d@acme.de | DE | 2026-12-01 |\n", 100000+i, i)
	}
	benchFinish(b, 1, rows.String()+"Failure in test not_null_customers_email: Got 10000 results")
}

// benchFinish runs one attempt per iteration to its start outside the timer,
// then times its end with the container's exit code exit and the log log.
func benchFinish(b *testing.B, exit int32, log string) {
	hour := time.Hour
	jobs := newFakeJobs()
	o := attempts.New(attempts.Config{Check: hour, Resend: hour, JobTTL: hour, Cleanup: hour, CreateBackoff: time.Millisecond,
		StoreWait: 10 * time.Second, StopPoll: time.Millisecond, StopWarn: hour}, jobs,
		slog.New(slog.NewTextHandler(io.Discard, nil)), attempts.WithRules(testRules), attempts.WithPolicy(holdingTestPolicy()),
		attempts.WithRecord(slog.New(slog.NewTextHandler(io.Discard, nil))))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	b.Cleanup(cancel)
	if err := o.Restore(ctx); err != nil {
		b.Fatal(err)
	}
	go o.Run(ctx, &fakeFiles{logs: map[string]string{}}, nil, nil)
	wait := func(i int, what string) {
		for {
			select {
			case m := <-o.Out():
				if m.Exit != nil && what == "exit" {
					return
				}
				if m.Progress != nil && m.Progress.AcceptedIntent > 0 && what == "accepted" {
					return
				}
			case <-ctx.Done():
				b.Fatalf("the owner sent no %s for iteration %d before the benchmark's deadline", what, i)
			}
		}
	}
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		att, name := fmt.Sprintf("a-%d", i), fmt.Sprintf("job-%d", i)
		if err := o.Take(ctx, run(uint64(i+1), att, name)); err != nil {
			b.Fatal(err)
		}
		wait(i, "accepted")
		b.StartTimer()
		jobs.set(name, ended(exit), log)
		wait(i, "exit")
	}
}
