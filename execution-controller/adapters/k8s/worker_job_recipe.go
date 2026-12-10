package k8s

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	corev1 "k8s.io/api/core/v1"
)

var _ ports.WorkerJobRecipes = (*Deployer)(nil)

// The ops of continuo's own Jobs the worker runs, which the validation image's
// runner takes as VALIDATION_OP.
const (
	ensureSchemaOp   = "ensure_schema"
	dropSchemaOp     = "drop_schema"
	dropDependentsOp = "drop_dependents"
)

const (
	// schemaJobRunTime bounds how long a schema Job's one DDL statement may
	// run once its pod started: a Job still running past it (a stuck
	// warehouse lock) is ended by Kubernetes and its try fails.
	schemaJobRunTime = 5 * time.Minute
	// dropStartTimeout and dropDeadline bound a dependents drop's Job: its pod
	// starts within the first and the Job ends within the second, both
	// counted from the Job's creation, which the worker makes by the drop's
	// start-by time (model.DependentsDropStartWithin), so even a drop that
	// runs to its deadline leaves the worker 10 seconds to read its log and
	// send its exit record within the 40 seconds the seed load's report
	// waits for it (model.DependentsDropWait).
	dropStartTimeout = 15 * time.Second
	dropDeadline     = 25 * time.Second
	// dropContainer is the name of the dependents drop's only container.
	dropContainer = "drop-dependents"
)

// candidateSchemaNameRe is the strict allowlist for candidate schema names: the
// literal "_candidate_" prefix followed by one or more [a-zA-Z0-9_]
// characters. The name reaches the validation image as an environment value,
// so a malformed name never reaches a recipe. The runtime of
// continuo-python-runtime 0.17.0 and later applies the same rule itself to
// every op that takes DBT_TARGET_SCHEMA.
var candidateSchemaNameRe = regexp.MustCompile(`^_candidate_[a-zA-Z0-9_]+$`)

// WorkerJobRecipe returns the recipe of one try of a schema Job
// (model.ModeSchemaCreate, model.ModeSchemaDrop) or of a dependents drop
// (model.ModeDependentsDrop), which the worker follows: one container of the
// validation image (VALIDATION_IMAGE) that runs its op through the
// validation entrypoint with the warehouse Secret (VALIDATION_WAREHOUSE_SECRET)
// and no storage keys, as the nonroot profile. A schema Job's op is
// ensure_schema or drop_schema on the candidate schema, its Job labelled
// app=continuo-schema-op, and its deadline the start timeout plus 5 minutes;
// the dependents drop's op is drop_dependents on the seed's relation and the
// objects, its Job labelled app=continuo-dependents-drop, which starts within
// 15 seconds and ends within 25. Neither label is
// app=dbt-job, so no such Job ever reaches execution-controller's own Job
// watch. A schema that is not a candidate schema, a missing validation image
// or warehouse Secret, and any other mode are refused, permanently.
func (d *Deployer) WorkerJobRecipe(mode model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	var (
		spec              corev1.PodSpec
		err               error
		kind              string
		labels            map[string]string
		startTimeout, end time.Duration
	)
	switch mode {
	case model.ModeSchemaCreate, model.ModeSchemaDrop:
		op := ensureSchemaOp
		if mode == model.ModeSchemaDrop {
			op = dropSchemaOp
		}
		if !candidateSchemaNameRe.MatchString(job.CandidateSchema) {
			return recipe.Recipe{}, errors.Join(events.ErrPermanent,
				fmt.Errorf("refusing to run %s on non-candidate schema %q", op, job.CandidateSchema))
		}
		spec, err = buildSchemaJobPodSpec(op, job.CandidateSchema)
		kind, startTimeout, end = recipe.KindSchema, d.startTimeout, d.startTimeout+schemaJobRunTime
		// app=continuo-schema-op is the label installed clusters select on:
		// the chart's NetworkPolicy lets these pods reach the bundled
		// warehouse by it.
		labels = map[string]string{"app": "continuo-schema-op", "schema-op": op,
			"candidate-schema": sanitizeK8sLabel(job.CandidateSchema)}
	case model.ModeDependentsDrop:
		spec, err = buildDropPodSpec(job.Schema, job.Table, job.Objects)
		kind, startTimeout, end = recipe.KindDependentsDrop, dropStartTimeout, dropDeadline
		labels = map[string]string{"app": "continuo-dependents-drop"}
	default:
		return recipe.Recipe{}, errors.Join(events.ErrPermanent, fmt.Errorf("a %s deployment is no schema Job or dependents drop", mode))
	}
	if err != nil {
		return recipe.Recipe{}, err
	}
	r, err := recipeFromPodSpec(spec)
	if err != nil {
		return recipe.Recipe{}, fmt.Errorf("job %s: %w", job.JobName, err)
	}
	start, err := recipeSeconds(int64(startTimeout.Seconds()))
	if err != nil {
		return recipe.Recipe{}, fmt.Errorf("job %s: start timeout: %w", job.JobName, err)
	}
	deadline, err := recipeSeconds(int64(end.Seconds()))
	if err != nil {
		return recipe.Recipe{}, fmt.Errorf("job %s: deadline: %w", job.JobName, err)
	}
	r.Job = recipe.Job{Name: job.JobName, Kind: kind, Labels: labels,
		StartTimeoutSeconds: start, DeadlineSeconds: deadline, StopOnStartError: true}
	return r, nil
}

// buildSchemaJobPodSpec constructs the pod of a schema Job: the validation
// image (VALIDATION_IMAGE) under the explicit validation command, with the
// operator's warehouse Secret attached via envFrom, invoking the
// ensure_schema or drop_schema op on DBT_TARGET_SCHEMA: one short-lived
// container that runs one DDL statement through the engine adapter and exits.
// No storage keys, no candidate SQL, no table.
func buildSchemaJobPodSpec(op, candidateSchema string) (corev1.PodSpec, error) {
	return validationOpPodSpec("schema-job", "the schema Job "+op, []corev1.EnvVar{
		{Name: "DBT_TARGET_SCHEMA", Value: candidateSchema},
		{Name: "VALIDATION_OP", Value: op},
	})
}

// buildDropPodSpec constructs the pod of a dependents drop: the validation
// image's runner with VALIDATION_OP=drop_dependents, the seed's relation as
// PROD_SCHEMA and TABLE_NAME, the objects as DROP_DEPENDENTS_OBJECTS, the
// relation as NODE_ID and the warehouse Secret.
func buildDropPodSpec(schema, table string, objects []string) (corev1.PodSpec, error) {
	nodeID := schema + "." + table
	return validationOpPodSpec(dropContainer, "the drop of the objects that read "+nodeID, []corev1.EnvVar{
		{Name: "VALIDATION_OP", Value: dropDependentsOp},
		{Name: "PROD_SCHEMA", Value: schema},
		{Name: "TABLE_NAME", Value: table},
		{Name: "DROP_DEPENDENTS_OBJECTS", Value: jsonNames(objects)},
		{Name: "NODE_ID", Value: nodeID},
	})
}

// validationOpPodSpec is the pod of one container, name, of the validation
// image that runs the validation entrypoint with env and the whole warehouse
// Secret, as continuo's own images run. subject names the pod in an error,
// which wraps events.ErrPermanent when VALIDATION_IMAGE or the warehouse
// Secret is not configured.
func validationOpPodSpec(name, subject string, env []corev1.EnvVar) (corev1.PodSpec, error) {
	image, err := validationImage(subject)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	whFrom, err := warehouseSecretEnvFrom(subject)
	if err != nil {
		return corev1.PodSpec{}, err
	}
	container := corev1.Container{
		Name:            name,
		Image:           image,
		ImagePullPolicy: validationImagePullPolicy(),
		// The image's default command runs the python-node harness, so the
		// validation entrypoint is selected explicitly here — the same one every
		// validation pod runs.
		Command:         model.ValidationCommand("", ""),
		Env:             env,
		EnvFrom:         whFrom,
		SecurityContext: nonrootProfile(),
	}
	spec := jobPodSpec()
	spec.Containers = []corev1.Container{container}
	withTmps(&spec)
	return spec, nil
}
