package logfollowertest_test

import (
	"io"
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A rotation leaves a reader that is open reading on through it, as the
// kubelet's follow does, while a reader opened after it gets only the bytes
// printed since, as Kubernetes serves only a log's newest file: nothing, when
// the container printed nothing since.
func TestAnOpenReaderReadsThroughARotationAndALaterOneOnlyWhatFollowsIt(t *testing.T) {
	ctx := logfollowertest.Within(t)
	logs := logfollowertest.New()
	logs.Write("job-1-a", "dbt-job", "before\n")
	open, err := logs.FollowLog(ctx, "job-1-a", "dbt-job")
	require.NoError(t, err)
	logs.Rotate("job-1-a", "dbt-job")
	logs.Write("job-1-a", "dbt-job", "after\n")
	later, err := logs.FollowLog(ctx, "job-1-a", "dbt-job")
	require.NoError(t, err)
	logs.Rotate("job-1-a", "dbt-job")
	latest, err := logs.FollowLog(ctx, "job-1-a", "dbt-job")
	require.NoError(t, err)
	logs.Close("job-1-a", "dbt-job")

	assert.Equal(t, "before\nafter\n", readAll(t, open))
	assert.Equal(t, "after\n", readAll(t, later))
	assert.Empty(t, readAll(t, latest))
	assert.Equal(t, "before\nafter\n", logs.Bytes("job-1-a", "dbt-job"), "the container printed every byte")
}

// A cut counts the bytes a reader read from where it started, also after a
// rotation.
func TestACutAfterARotationCountsFromTheReadersStart(t *testing.T) {
	logs := logfollowertest.New()
	logs.Write("job-1-a", "dbt-job", "rotated away\n")
	logs.Rotate("job-1-a", "dbt-job")
	logs.Write("job-1-a", "dbt-job", "one\ntwo\n")
	logs.Cut("job-1-a", "dbt-job", len("one\n"))
	r, err := logs.FollowLog(logfollowertest.Within(t), "job-1-a", "dbt-job")
	require.NoError(t, err)
	assert.Equal(t, "one\n", readAll(t, r), "the reader ends once it read the cut's bytes, while the container runs")
}

func readAll(t *testing.T, r io.ReadCloser) string {
	t.Helper()
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(data)
}

// The fake keeps the contract the real adapter keeps.
func TestTheFakeKeepsTheLogFollowersContract(t *testing.T) {
	logfollowertest.RunContract(t, func(*testing.T) logfollowertest.Logs { return logfollowertest.New() })
}
