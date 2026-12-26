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
// the benchmark.
const dueJobs = 50

// BenchmarkAnAttemptEndsWhileTheSweepDeletes times the end of one attempt
// while the sweep waits on a delete: from the read that shows the attempt's
// container ended until the owner hands the connector the attempt's exit
// record. 50 Jobs whose debugging window passed are due, and Kubernetes holds
// the sweep's first delete back for the whole benchmark, as a client that
// waits at its rate limit does, so every iteration ends its attempt while
// that cleanup is under way, and no Jobs pile up however many iterations run.
// It uses the fakes of these tests. An owner whose loop waited for its
// cleanup would send no exit record: the iteration fails after 30 seconds.
//
// Run from worker:
//
//	go test -run '^$' -bench 'BenchmarkAnAttemptEndsWhileTheSweepDeletes' -count 10 ./service/attempts/
func BenchmarkAnAttemptEndsWhileTheSweepDeletes(b *testing.B) {
	hour := time.Hour
	jobs := newFakeJobs()
	jobs.addStored("kept", dueJobs, time.Now().Add(-hour))
	release := jobs.holdDeletes()
	b.Cleanup(release)
	o := attempts.New(attempts.Config{Check: hour, Resend: hour, JobTTL: time.Minute, Cleanup: 10 * time.Millisecond,
		CreateBackoff: time.Millisecond, StoreWait: 10 * time.Second, StopPoll: time.Millisecond, StopWarn: hour}, jobs,
		slog.New(slog.NewTextHandler(io.Discard, nil)), attempts.WithRules(testRules), attempts.WithPolicy(holdingTestPolicy()),
		attempts.WithRecord(slog.New(slog.NewTextHandler(io.Discard, nil))))
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(cancel)
	if err := o.Restore(ctx); err != nil {
		b.Fatal(err)
	}
	go o.Run(ctx, &fakeFiles{logs: map[string]string{}}, nil, nil, nil)
	wait := func(i int, what string) {
		deadline := time.After(30 * time.Second)
		for {
			select {
			case m := <-o.Out():
				if m.Exit != nil && what == "exit" {
					return
				}
				if m.Progress != nil && m.Progress.AcceptedIntent > 0 && what == "accepted" {
					return
				}
			case <-deadline:
				b.Fatalf("the owner sent no %s for iteration %d within 30 seconds", what, i)
			}
		}
	}
	for len(jobs.deletesStarted()) == 0 {
		time.Sleep(time.Millisecond)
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
		jobs.set(name, ended(0), "")
		wait(i, "exit")
	}
}
