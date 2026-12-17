package stage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/stage"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTheCheckSQLStepWritesTheBuildsSQLForACandidateSchema(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, stage.CheckSQL([]string{dir, "_candidate_worker_w"}))
	create, err := os.ReadFile(filepath.Join(dir, checks.CreateSQLFile)) //nolint:gosec // G304: the file the step just wrote in the test's own folder
	require.NoError(t, err)
	assert.Equal(t, "SELECT 1 AS worker_check\n", string(create))
	read, err := os.ReadFile(filepath.Join(dir, checks.ReadSQLFile)) //nolint:gosec // G304: the file the step just wrote in the test's own folder
	require.NoError(t, err)
	assert.Equal(t, "SELECT * FROM _candidate_worker_w.worker_check\n", string(read))
}

func TestTheCheckSQLStepRefusesAnythingButACandidateSchema(t *testing.T) {
	dir := t.TempDir()
	assert.ErrorContains(t, stage.CheckSQL([]string{dir, "analytics"}), "only for a candidate schema")
	assert.ErrorContains(t, stage.CheckSQL([]string{dir, "_candidate_x; DROP TABLE t"}), "only for a candidate schema")
	assert.ErrorContains(t, stage.CheckSQL([]string{dir}), "takes a folder and a candidate schema")
}

// The images check runs the stage-in step with no file through the variable
// the stage steps read.
func TestTheImagesCheckGivesTheStageInStepItsVariable(t *testing.T) {
	assert.Equal(t, stage.Env, checks.StageFilesEnv)
}
