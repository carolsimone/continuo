package attempts_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/attempts"
)

// dueJobs is how many Jobs whose debugging window passed the sweep finds in
// the benchmark, and sweepDelete how long each of their deletes takes, as a
// delete that waits at the Kubernetes client's rate limit does.
const (
	dueJobs     = 50
	sweepDelete = 10 * time.Millisecond
)

// BenchmarkAnAttemptEndsWhileTheSweepDeletes times the end of one attempt
// while the sweep deletes Jobs whose debugging window passed: from the read
// that shows the attempt's container ended until the owner hands the
// connector the attempt's exit record. Each iteration puts 50 such Jobs in
// Kubernetes, each delete taking 10 ms, and ends the attempt once a delete
// has started, with the fakes of these tests.
//
// Run from worker:
//
//	go test -run '^$' -bench 'BenchmarkAnAttemptEndsWhileTheSweepDeletes' -benchtime 5x -count 10 ./service/attempts/
func BenchmarkAnAttemptEndsWhileTheSweepDeletes(b *testing.B) {
	hour := time.Hour
	jobs := newFakeJobs()
	jobs.deleteDelay = sweepDelete
	o := attempts.New(attempts.Config{Check: hour, Resend: hour, JobTTL: time.Minute, Cleanup: 10 * time.Millisecond,
		CreateBackoff: time.Millisecond, StoreWait: 10 * time.Second, StopPoll: time.Millisecond, StopWarn: hour}, jobs,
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
		started := len(jobs.deletesStarted())
		jobs.addStored(fmt.Sprintf("kept-%d", i), dueJobs, time.Now().Add(-hour))
		att, name := fmt.Sprintf("a-%d", i), fmt.Sprintf("job-%d", i)
		if err := o.Take(ctx, run(uint64(i+1), att, name)); err != nil {
			b.Fatal(err)
		}
		wait(i, "accepted")
		for len(jobs.deletesStarted()) <= started {
			if ctx.Err() != nil {
				b.Fatalf("the sweep deleted no Job in iteration %d before the benchmark's deadline", i)
			}
			time.Sleep(time.Millisecond)
		}
		b.StartTimer()
		jobs.set(name, ended(0), "")
		wait(i, "exit")
	}
}
