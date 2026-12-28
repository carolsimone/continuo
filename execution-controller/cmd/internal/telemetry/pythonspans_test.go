package telemetry

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// The Python runtime writes a query down when it has ended: the time the
// machine's clock had when it sent the query, and that time plus how long the
// query took. So the setting that counts is the one the clock had when the query
// was sent, however long ago that was. The runtime writes the query down when it
// sends it too, but not in version 0.22.0, and the times are the same either way.
// No test can set that clock, so each case gives what it reads. The telemetry
// process looks at it each second, and the machine sets it 2.5 and 5.5 seconds
// after mask started.
func TestAQueryKeepsItsTimesThoughTheMachineSetsItsClockMeanwhile(t *testing.T) {
	t.Parallel()
	const ms = time.Millisecond
	started := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	for name, c := range map[string]struct{ first, second time.Duration }{
		"not at all":                  {0, 0},
		"ahead, then more":            {5 * time.Second, time.Hour},
		"ahead, then back":            {5 * time.Second, 0},
		"back, then ahead":            {-time.Hour, 5 * time.Second},
		"300 ms ahead, then more":     {300 * ms, 600 * ms},
		"300 ms back, and once ahead": {-300 * ms, 300 * ms},
	} {
		// set is how far the machine's clock is ahead at at.
		set := func(at time.Duration) time.Duration {
			switch {
			case at < 2500*ms:
				return 0
			case at < 5500*ms:
				return c.first
			}
			return c.second
		}
		// The queries, by when they ended.
		type times struct{ sent, ended time.Duration }
		queries := []times{
			{100 * ms, 1100 * ms},
			{1600 * ms, 2550 * ms},
			{1200 * ms, 3400 * ms},
			{1300 * ms, 4400 * ms},
			{4100 * ms, 4500 * ms},
			{1400 * ms, 8400 * ms},
			{4200 * ms, 8500 * ms},
			{7100 * ms, 8600 * ms},
			{8700 * ms, 8800 * ms},
		}
		// The lines of the file, each with the time at which the runtime writes it.
		type line struct {
			at   time.Duration
			text string
		}
		var whenSent, whenEnded []line
		for i, q := range queries {
			sent := started.Add(q.sent + set(q.sent))
			text := func(name, kind string, end time.Time) string {
				return fmt.Sprintf(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"%032x","name":%q,"startTimeUnixNano":"%d","endTimeUnixNano":"%d",`+
					`"attributes":[{"key":%q,"value":{"stringValue":"SELECT"}}]}]}]}]}`+"\n", i+1, name, sent.UnixNano(), end.UnixNano(), kind)
			}
			whenSent = append(whenSent, line{q.sent, text("query sent", "continuo.query.kind", sent)})
			whenEnded = append(whenEnded, line{q.ended, text("SELECT", nodetelemetry.AttrDBOperationName, sent.Add(q.ended-q.sent))})
		}
		for version, lines := range map[string][]line{"sent and ended": slices.Concat(whenSent, whenEnded), "only ended": whenEnded} {
			t.Run(name+", "+version, func(t *testing.T) {
				t.Parallel()
				slices.SortFunc(lines, func(a, b line) int { return cmp.Compare(a.at, b.at) })
				folder := t.TempDir()
				file, err := os.Create(filepath.Join(folder, "python-runtime-spans.jsonl")) //nolint:gosec // G304: the test's own file
				require.NoError(t, err)
				defer file.Close()
				clock, python := newMachineClock(started), newPythonSpans(os.DirFS(folder))
				var b breakdown

				for look, written := 1000*ms, 0; look <= 9000*ms; look += 1000 * ms {
					for ; written < len(lines) && lines[written].at < look; written++ {
						_, err := file.WriteString(lines[written].text)
						require.NoError(t, err)
					}
					python.read(&b, lookAt(&clock, look, set(look)))
				}

				var got []times
				for _, q := range b.slowest {
					got = append(got, times{q.sent, q.ended})
				}
				assert.Equal(t, queries, got)
			})
		}
	}
}
