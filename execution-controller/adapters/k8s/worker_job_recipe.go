package k8s

import (
	"errors"
	"fmt"
	"os"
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
	ensureSchemaOp = "ensure_schema"
	dropSchemaOp   = "drop_schema"
	probeViewsOp   = "probe_views"
)

const (
	// schemaJobRunTime bounds how long a schema Job's one DDL statement may
	// run once its pod started: a Job still running past it (a stuck
	// warehouse lock) is ended by Kubernetes and its try fails.
	schemaJobRunTime = 5 * time.Minute
	// probeStartTimeout and probeDeadline bound a view probe's Job: its pod
	// starts within the first and the Job ends within the second, both
	// counted from the Job's creation, which the worker makes by the probe's
	// start-by time (model.ViewProbeStartWithin), so the probe normally
	// answers within the 40 seconds the seed load's report waits for it
	// (model.ViewProbeWait).
	probeStartTimeout = 20 * time.Second
	probeDeadline     = 30 * time.Second
	// probeContainer is the name of the view probe's only container.
	probeContainer = "probe-views"
)

// candidateSchemaNameRe is the strict allowlist for candidate schema names: the
// literal "_candidate_" prefix followed by one or more [a-zA-Z0-9_]
// characters. The name reaches the validation image as an environment value,
// so a malformed name never reaches a recipe. The runtime of
// continuo-python-runtime 0.17.0 and later applies the same rule itself to
// every op that takes DBT_TARGET_SCHEMA.
var candidateSchemaNameRe = regexp.MustCompile(`^_candidate_[a-zA-Z0-9_]+$`)

// WorkerJobRecipe returns the recipe of one try of a schema Job
// (model.ModeSchemaCreate, model.ModeSchemaDrop) or of a view probe
// (model.ModeViewProbe), which the worker follows: one container of the
// validation image (VALIDATION_IMAGE) that runs its op through the
// validation entrypoint with the warehouse Secret (VALIDATION_WAREHOUSE_SECRET)
// and no storage keys, as the nonroot profile. A schema Job's op is
// ensure_schema or drop_schema on the candidate schema, its Job labelled
// app=continuo-schema-op, and its deadline the start timeout plus 5 minutes;
// the probe's op is probe_views on the views, its Job labelled
// app=continuo-probe, which starts within 20 seconds and ends within 30. Neither label is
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
	case model.ModeViewProbe:
		spec, err = buildProbePodSpec(job.NodeID, job.Views)
		kind, startTimeout, end = recipe.KindViewProbe, probeStartTimeout, probeDeadline
		labels = map[string]string{"app": "continuo-probe"}
	default:
		return recipe.Recipe{}, errors.Join(events.ErrPermanent, fmt.Errorf("a %s deployment is no schema Job or view probe", mode))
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

// buildProbePodSpec constructs the pod of a view probe: the validation
// image's runner with VALIDATION_OP=probe_views, the views as PROBE_VIEWS,
// nodeID as NODE_ID and the warehouse Secret.
func buildProbePodSpec(nodeID string, views []string) (corev1.PodSpec, error) {
	return validationOpPodSpec(probeContainer, "the view probe of node "+nodeID, []corev1.EnvVar{
		{Name: "VALIDATION_OP", Value: probeViewsOp},
		{Name: "PROBE_VIEWS", Value: jsonNames(views)},
		{Name: "NODE_ID", Value: nodeID},
	})
}

// validationOpPodSpec is the pod of one container, name, of the validation
// image that runs the validation entrypoint with env and the whole warehouse
// Secret, as continuo's own images run. subject names the pod in an error,
// which wraps events.ErrPermanent when VALIDATION_IMAGE or the warehouse
// Secret is not configured.
func validationOpPodSpec(name, subject string, env []corev1.EnvVar) (corev1.PodSpec, error) {
	image := os.Getenv("VALIDATION_IMAGE")
	if image == "" {
		return corev1.PodSpec{}, fmt.Errorf("%w: VALIDATION_IMAGE not configured (set it to the matching continuo-python-runtime-<engine> image) for %s",
			events.ErrPermanent, subject)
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
