package reports

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
)

const deadline = "stopped at its deadline: its timeout of 1 minute, plus the time its pod was given to start"

// An attempt stopped at its deadline says so first, then what its log said:
// the log's last lines seldom tell that a limit was passed.
func TestFailureMessage_ADeadlineComesBeforeTheLogsMessage(t *testing.T) {
	f := model.AttemptFacts{Reason: pkgmodel.FailureReasonDeadlineExceeded, Message: deadline, LogMessage: "12:04:01  Running with dbt=1.12.0\n12:04:03  1 of 1 START sql table model"}
	assert.Equal(t, deadline+"\n12:04:01  Running with dbt=1.12.0\n12:04:03  1 of 1 START sql table model", FailureMessage(f, 4096))

	f.LogMessage = ""
	assert.Equal(t, deadline, FailureMessage(f, 4096), "an attempt with no log says it alone")
}

// The whole message stays within the limit and the cut falls in the log's
// part, marked once, though the log's message was already cut to the limit
// when it was recorded.
func TestFailureMessage_ALongLogIsCutAndTheDeadlineStaysWhole(t *testing.T) {
	const limit = 200
	recorded := TruncateMessage(strings.Repeat("x", 5000), limit)
	f := model.AttemptFacts{Reason: pkgmodel.FailureReasonDeadlineExceeded, Message: deadline, LogMessage: recorded}

	got := FailureMessage(f, limit)

	assert.Equal(t, deadline+"\n"+strings.Repeat("x", limit-len(deadline)-1)+"...[truncated]", got)
}

// Any other failure reports its log's message alone, whatever the container
// said, and what the container said only when the log gave nothing.
func TestFailureMessage_AnyOtherFailureReportsItsLogsMessageAlone(t *testing.T) {
	f := model.AttemptFacts{Reason: pkgmodel.FailureReasonExitCode, Message: "exited with code 1", LogMessage: "Database Error: division by zero"}
	assert.Equal(t, "Database Error: division by zero", FailureMessage(f, 4096))

	f.LogMessage = ""
	assert.Equal(t, "exited with code 1", FailureMessage(f, 4096))
	assert.Equal(t, "exited...[truncated]", FailureMessage(f, 6))
}

const killed = "the dbt Job of project sales was killed at its memory limit of 1Gi; an admin can raise it (worker.projectJobSizes)"

// An attempt killed at its memory limit says so first, with the limit and the
// setting that raises it, then what its log said: the log of a killed container
// stops wherever it was.
func TestFailureMessage_AMemoryKillComesBeforeTheLogsMessage(t *testing.T) {
	f := model.AttemptFacts{Reason: pkgmodel.FailureReasonOOMKilled, Message: killed, LogMessage: "12:04:03  1 of 1 START sql table model"}
	assert.Equal(t, killed+"\n12:04:03  1 of 1 START sql table model", FailureMessage(f, 4096))

	f.Reason = pkgmodel.FailureReasonOOMKilledAtMaximum
	assert.Equal(t, killed+"\n12:04:03  1 of 1 START sql table model", FailureMessage(f, 4096), "a kill at the project's maximum too")

	f.Reason = pkgmodel.FailureReasonStepOOMKilled
	assert.Equal(t, killed+"\n12:04:03  1 of 1 START sql table model", FailureMessage(f, 4096), "a kill of one of continuo's own steps too")

	f.LogMessage = ""
	assert.Equal(t, killed, FailureMessage(f, 4096), "an attempt with no log says it alone")
}
