package attempts_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/service/attempts"
)

// BenchmarkRun_ATasksRunIsAccepted times the owner acting on one Run whose
// recipe is the golden recipe of a dbt run (pkg/recipe/testdata), from Take
// until the owner hands the connector the Progress that reports it accepted,
// with the fake Jobs of these tests. BenchmarkRun_ARefusedRun times a Run the
// owner refuses before it creates a Job, until its exit record is handed on.
// The owner follows the chart's default rules for these images (testRules),
// knowing the golden recipe's continuo-dbt image as continuo's own, and
// writes its log to nowhere. It checks its Jobs once an hour, so the Jobs the
// iterations leave behind are not read while the benchmark runs. An exit
// record where an accepted Run is awaited fails the benchmark at once.
//
// Run from worker:
//
//	go test -run '^$' -bench 'BenchmarkRun_' -benchmem -count 10 ./service/attempts/
func BenchmarkRun_ATasksRunIsAccepted(b *testing.B) {
	golden := goldenRecipe(b, "dbt-run")
	benchRun(b, golden, func(r *recipe.Recipe) { *r = golden }, func(m protocol.Outgoing) bool {
		if m.Exit != nil {
			b.Fatalf("the owner refused the golden Run: %s", m.Exit.PlatformText)
		}
		return m.Progress != nil && m.Progress.AcceptedIntent > 0
	})
}

func BenchmarkRun_ARefusedRun(b *testing.B) {
	golden := goldenRecipe(b, "dbt-run")
	benchRun(b, golden, func(r *recipe.Recipe) { *r = golden; r.Version = 9 }, func(m protocol.Outgoing) bool { return m.Exit != nil })
}

// benchRun hands the owner one Run per iteration, its recipe shaped by shape
// and its Job named for the iteration, and waits for the message done
// recognises, failing once the benchmark ran 10 minutes. The owner's rules
// know golden's mask-setup image as continuo's continuo-dbt.
func benchRun(b *testing.B, golden recipe.Recipe, shape func(*recipe.Recipe), done func(protocol.Outgoing) bool) {
	hour := time.Hour
	o := attempts.New(attempts.Config{Check: hour, Resend: hour, JobTTL: hour, Cleanup: hour, CreateBackoff: time.Millisecond,
		StoreWait: time.Second, StopPoll: time.Millisecond, StopWarn: hour}, newFakeJobs(),
		slog.New(slog.NewTextHandler(io.Discard, nil)), attempts.WithRules(rulesKnowing(golden)), attempts.WithPolicy(holdingTestPolicy()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	b.Cleanup(cancel)
	if err := o.Restore(ctx); err != nil {
		b.Fatal(err)
	}
	go o.Run(ctx, &fakeFiles{logs: map[string]string{}}, nil, nil, nil)
	b.ResetTimer()
	for i := range b.N {
		intent := run(uint64(i+1), fmt.Sprintf("a-%d", i), "")
		shape(&intent.Run.Recipe)
		intent.Run.Recipe.Job.Name = fmt.Sprintf("job-%d", i)
		if err := o.Take(ctx, intent); err != nil {
			b.Fatal(err)
		}
		for answered := false; !answered; {
			select {
			case m := <-o.Out():
				answered = done(m)
			case <-ctx.Done():
				b.Fatalf("the owner did not answer the Run of iteration %d before the benchmark's deadline", i)
			}
		}
	}
}

// goldenRecipe reads the golden recipe name of pkg/recipe/testdata.
func goldenRecipe(b *testing.B, name string) recipe.Recipe {
	b.Helper()
	raw, err := os.ReadFile("../../../pkg/recipe/testdata/" + name + ".recipe.json") //nolint:gosec // G304: one of the golden files execution-controller's tests write.
	if err != nil {
		b.Fatal(err)
	}
	r, err := recipe.Decode(raw)
	if err != nil {
		b.Fatal(err)
	}
	return r
}

// rulesKnowing is testRules with r's mask-setup image as continuo's
// continuo-dbt image, so the rules read the folder that step writes as the
// worker's own copy of mask.
func rulesKnowing(r recipe.Recipe) rules.Rules {
	out := testRules
	for _, c := range r.Containers {
		if c.Name == recipe.MaskSetupContainer {
			out.ContinuoDbt = c.Image
		}
	}
	return out
}
