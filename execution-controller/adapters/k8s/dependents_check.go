package k8s

import (
	"encoding/json"
	"fmt"
	"os"

	validationmodel "github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	corev1 "k8s.io/api/core/v1"
)

// dependentsCheckInitContainer returns the init container that runs the seed
// dependents check p against the warehouse: the validation image's runner with
// VALIDATION_OP=dependents_check, the seed's relation split into PROD_SCHEMA and
// TABLE_NAME, and nodeID as NODE_ID. It runs the runner as its one plain
// command, so the runner's exit code is the container's: in check mode a stop
// fails the init container and the pod never reaches dbt, and in report mode
// the runner (continuo-python-runtime 0.17.0 and later, the chart's floor)
// exits 0 by itself, so only a failure below its own code (a crash before it
// starts, an out-of-memory kill) fails the container. The error wraps
// events.ErrPermanent when VALIDATION_IMAGE or the warehouse Secret is not
// configured, or the relation does not split on its first dot into a schema
// and a table.
func dependentsCheckInitContainer(p seedreload.DependentsCheck, nodeID string) (corev1.Container, error) {
	image := os.Getenv("VALIDATION_IMAGE")
	if image == "" {
		return corev1.Container{}, fmt.Errorf("%w: VALIDATION_IMAGE not configured (set it to the matching continuo-python-runtime-<engine> image) for the dependents check of node %s",
			events.ErrPermanent, nodeID)
	}
	schema, table, ok := validationmodel.SeedRelation(p.Relation)
	if !ok {
		return corev1.Container{}, fmt.Errorf("%w: dependents check relation %q of node %s is not <schema>.<table>",
			events.ErrPermanent, p.Relation, nodeID)
	}
	whFrom, err := warehouseSecretEnvFrom("the dependents check of node " + nodeID)
	if err != nil {
		return corev1.Container{}, err
	}
	return corev1.Container{
		Name:            validationmodel.DependentsCheckContainer,
		Image:           image,
		ImagePullPolicy: validationImagePullPolicy(),
		Command:         validationmodel.ValidationCommand("", ""),
		Env: []corev1.EnvVar{
			{Name: "VALIDATION_OP", Value: "dependents_check"},
			{Name: "DEPENDENTS_CHECK_MODE", Value: string(p.Mode)},
			{Name: "DEPENDENTS_CHECK_ENGINE_FAMILY", Value: string(p.Family)},
			{Name: "PROD_SCHEMA", Value: schema},
			{Name: "TABLE_NAME", Value: table},
			{Name: "DEPENDENTS_CHECK_ALLOWED", Value: jsonNames(p.Allowed)},
			{Name: "DEPENDENTS_CHECK_ACKNOWLEDGED", Value: jsonNames(p.Acknowledged)},
			{Name: "NODE_ID", Value: nodeID},
		},
		EnvFrom:         whFrom,
		SecurityContext: continuoImageSecurityContext(),
	}, nil
}

// jsonNames renders names as a JSON array, `[]` when names is nil or empty,
// never `null`. Encoding a list of strings cannot fail.
func jsonNames(names []string) string {
	if names == nil {
		names = []string{}
	}
	raw, _ := json.Marshal(names)
	return string(raw)
}
