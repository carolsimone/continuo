package attempts_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/diskspool"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/bucketlogs"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logbuckettest"
	"github.com/stretchr/testify/require"
)

// BenchmarkFinish_ASucceededAttempt times the end of one attempt whose main
// container printed a log of about 1 MiB and exited 0, and
// BenchmarkFinish_AFailedAttempt one whose container printed a run of 10,000
// table rows and an error line, about 1 MiB too, and exited 1: from the read
// that shows the container ended until the owner hands the connector the
// attempt's exit record. It covers the one pass over the log (the bucket
// copy, the record's facts and the failed-log copy), handing over the
// failed-log copy, and sealing the record. The container logs are the fake of
// these tests, handed what the container printed before the timer starts; the
// customer's bucket and the worker's two folders of logs are folders on disk
// (diskBucket, adapters/diskspool), and the failed-log copy goes to
// io.Discard (discardLogs), so the benchmark counts what the worker
// allocates, not the bytes a store in memory would keep.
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

// BenchmarkFinish_ALoudSucceededAttempt and BenchmarkFinish_ALoudFailedAttempt
// time the end of one attempt whose main container printed 10 MB in lines of
// about 1 KB, as the after-split benchmark's loud models do, and exited 0 or
// 1: what the worker allocates for one loud log at its end.
func BenchmarkFinish_ALoudSucceededAttempt(b *testing.B) {
	benchFinish(b, 0, shoutLog())
}

func BenchmarkFinish_ALoudFailedAttempt(b *testing.B) {
	benchFinish(b, 1, shoutLog()+"Runtime Error in model loud_model: the shout stopped")
}

// shoutLog is 10,240 lines of about 1 KB, 10 MB in all.
func shoutLog() string {
	var log strings.Builder
	for i := range 10240 {
		fmt.Fprintf(&log, "%05d %s\n", i, strings.Repeat("shout ", 170))
	}
	return log.String()
}

// benchFinish runs one attempt per iteration to its start outside the timer,
// and hands the container log what it printed, then times its end with the
// container's exit code exit and the log log.
func benchFinish(b *testing.B, exit int32, log string) {
	hour := time.Hour
	jobs := newFakeJobs()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	b.Cleanup(cancel)
	folder := func(name string) *diskspool.Spool {
		s, err := diskspool.New(filepath.Join(b.TempDir(), name))
		if err != nil {
			b.Fatal(err)
		}
		return s
	}
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	copies := bucketlogs.New(bucketlogs.Config{EndWait: time.Millisecond}, jobs.logs, diskBucket{folder("bucket")}, folder("logs"),
		folder("failed-logs"), discard)
	o := attempts.New(attempts.Config{Check: hour, Resend: hour, JobTTL: hour, Cleanup: hour, CreateBackoff: time.Millisecond,
		StoreWait: 10 * time.Second, StopPoll: time.Millisecond, StopWarn: hour}, jobs, discard, attempts.WithRules(testRules),
		attempts.WithPolicy(holdingTestPolicy()), attempts.WithRecord(discard), attempts.WithLogCopies(copies))
	if err := o.Restore(ctx); err != nil {
		b.Fatal(err)
	}
	go o.Run(ctx, discardLogs{}, nil, nil, nil)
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
		printing := ended(exit).Pods[0].Main
		printing.Terminated = false
		jobs.mu.Lock()
		jobs.print(name+"-0", printing, log)
		jobs.mu.Unlock()
		b.StartTimer()
		jobs.set(name, ended(exit), log)
		wait(i, "exit")
	}
}

// discardLogs takes every failed-log copy it is handed and keeps none of it.
type discardLogs struct{}

func (discardLogs) DeliverLog(_ context.Context, att string, log io.Reader) (string, string, error) {
	if _, err := io.Copy(io.Discard, log); err != nil {
		return "", "", err
	}
	return "logs/" + att + ".log", "", nil
}

// diskBucket is the customer's bucket in a folder on disk, for the
// benchmarks: an upload is a copy in a folder (adapters/diskspool), so the
// bytes a benchmark writes are not counted as allocated.
// TestDiskBucketKeepsTheContract holds it to the contract of ports.LogBucket.
type diskBucket struct{ folder *diskspool.Spool }

const diskBucketLocation = "s3://bench-logs/continuo/"

func (d diskBucket) Location(key string) string { return diskBucketLocation + key }

func (d diskBucket) KeyOf(location string) (string, bool) {
	key, ok := strings.CutPrefix(location, diskBucketLocation)
	if !ok || key == "" || strings.Contains("/"+key+"/", "/../") {
		return "", false
	}
	return key, true
}

func (d diskBucket) OpenUpload(_ context.Context, key string) (ports.LogUpload, error) {
	f, err := d.folder.Create(key)
	if err != nil {
		return nil, err
	}
	return &diskUpload{file: f}, nil
}

func (d diskBucket) Read(_ context.Context, key string) (io.ReadCloser, error) {
	return d.folder.Open(key)
}

func (d diskBucket) Check(context.Context) error { return nil }

// diskUpload is an upload of diskBucket: Close keeps the copy, Abort
// discards it, and either does nothing once one of them ran.
type diskUpload struct {
	file  ports.SpoolFile
	ended bool
}

func (u *diskUpload) Write(p []byte) (int, error) { return u.file.Write(p) }

func (u *diskUpload) Close() error {
	if u.ended {
		return nil
	}
	u.ended = true
	return u.file.Complete()
}

func (u *diskUpload) Abort() error {
	if u.ended {
		return nil
	}
	u.ended = true
	return u.file.Discard()
}

// The benchmarks' bucket on disk keeps the contract every customer's bucket
// keeps.
func TestDiskBucketKeepsTheContract(t *testing.T) {
	logbuckettest.RunContract(t, func(t *testing.T) ports.LogBucket {
		folder, err := diskspool.New(t.TempDir())
		require.NoError(t, err)
		return diskBucket{folder}
	})
}
