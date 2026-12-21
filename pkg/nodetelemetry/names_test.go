package nodetelemetry_test

import (
	"maps"
	"os"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

// The glossary defines each stage with a sentence that starts with "The
// stage". Every stage has the span of its name but warehouse time, which is
// the query spans. Runtime start and runtime work have one span per runtime.
func TestEveryStageOfTheGlossaryHasItsSpan(t *testing.T) {
	glossary, err := os.ReadFile("../../GLOSSARY.md")
	require.NoError(t, err)
	var stages []string
	for _, stage := range regexp.MustCompile(`(?m)^\*\*(.+)\*\*:\nThe stage\b`).FindAllSubmatch(glossary, -1) {
		stages = append(stages, string(stage[1]))
	}

	assert.Equal(t, []string{
		nodetelemetry.SpanContinuoLeaseWait,
		nodetelemetry.SpanContinuoWait,
		nodetelemetry.SpanKubernetesWait,
		nodetelemetry.SpanKubernetesStart,
		"Runtime start",
		"Warehouse time",
		"Runtime work",
		nodetelemetry.SpanContinuoEnd,
	}, stages)
	assert.Contains(t, string(glossary), nodetelemetry.SpanDbtStart+" or "+nodetelemetry.SpanPythonStart)
	assert.Contains(t, string(glossary), nodetelemetry.SpanDbtWork+" or "+nodetelemetry.SpanPythonWork)
}

func TestEveryWarehouseEngineHasItsSystemName(t *testing.T) {
	systemNames := map[string]string{
		"postgres": nodetelemetry.DBSystemNamePostgresql,
		"trino":    nodetelemetry.DBSystemNameTrino,
		"duckdb":   nodetelemetry.DBSystemNameDuckdb,
	}

	assert.ElementsMatch(t, warehouse.Engines(), slices.Collect(maps.Keys(systemNames)))
	assert.ElementsMatch(t, nodetelemetry.DBSystemNameValues, slices.Collect(maps.Values(systemNames)))
}

// continuo builds no external node, so none has an attempt.
func TestEveryRuntimeThatRunsAnAttemptIsListed(t *testing.T) {
	var runtimes []string
	for _, runtime := range model.NodeRuntimes() {
		if runtime != model.NodeRuntimeExternal {
			runtimes = append(runtimes, string(runtime))
		}
	}

	assert.Equal(t, runtimes, nodetelemetry.NodeRuntimeValues)
}
