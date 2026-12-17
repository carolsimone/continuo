package recipes

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// The ops of continuo's own Jobs the worker runs, which the validation image's
// runner takes as VALIDATION_OP: the schema Jobs, the dependents drop and the
// table check.
const (
	ensureSchemaOp   = "ensure_schema"
	dropSchemaOp     = "drop_schema"
	dropDependentsOp = "drop_dependents"
	tablesExistOp    = "tables_exist"
)

const (
	// schemaJobRunTime bounds how long a schema Job's one DDL statement may
	// run once its pod started: a Job still running past it (a stuck
	// warehouse lock) is ended and its try fails.
	schemaJobRunTime = 5 * time.Minute
	// dropStartTimeout and dropDeadline bound a dependents drop's Job: its pod
	// starts within the first and the Job ends within the second, both
	// counted from the Job's creation, which the worker makes by the drop's
	// start-by time (model.DependentsDropStartWithin), so even a drop that
	// runs to its deadline leaves the worker 10 seconds to read its log and
	// send its exit record within the 55 seconds the seed load's report
	// waits for it (model.DependentsDropWait).
	dropStartTimeout = 20 * time.Second
	dropDeadline     = 30 * time.Second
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
// validation entrypoint with the project's own login (the Job names the
// project: the releasing project of a schema Job, the seed's of a dependents
// drop) and no storage keys, as the nonroot profile. A schema Job's op is
// ensure_schema or drop_schema on the candidate schema, its Job labelled
// app=continuo-schema-op, and its deadline the start timeout plus 5 minutes;
// the dependents drop's op is drop_dependents on the seed's relation and the
// objects, its Job labelled app=continuo-dependents-drop, which starts within
// 20 seconds and ends within 30. A schema that is not a candidate schema, a
// missing validation image, a Job that names no project, and any other mode
// are refused, permanently.
func (b *Builder) WorkerJobRecipe(mode model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	var (
		p                 pod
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
		p, err = schemaJobPod(op, job.CandidateSchema)
		kind, startTimeout, end = recipe.KindSchema, b.startTimeout, b.jobDeadline(mode, 0)
		// app=continuo-schema-op names the Job's kind to an operator; the
		// chart's NetworkPolicies select the pods of every Job of the worker
		// by the worker's own label, continuo.dev/worker.
		labels = map[string]string{"app": "continuo-schema-op", "schema-op": op,
			"candidate-schema": labelValue(job.CandidateSchema)}
	case model.ModeDependentsDrop:
		p, err = dropPod(job.Schema, job.Table, job.Objects)
		kind, startTimeout, end = recipe.KindDependentsDrop, dropStartTimeout, b.jobDeadline(mode, 0)
		labels = map[string]string{"app": "continuo-dependents-drop"}
	default:
		return recipe.Recipe{}, errors.Join(events.ErrPermanent, fmt.Errorf("a %s deployment is no schema Job or dependents drop", mode))
	}
	if err != nil {
		return recipe.Recipe{}, err
	}
	start, err := recipeSeconds(int64(startTimeout.Seconds()))
	if err != nil {
		return recipe.Recipe{}, fmt.Errorf("job %s: start timeout: %w", job.JobName, err)
	}
	deadline, err := recipeSeconds(int64(end.Seconds()))
	if err != nil {
		return recipe.Recipe{}, fmt.Errorf("job %s: deadline: %w", job.JobName, err)
	}
	if job.Project == "" {
		return recipe.Recipe{}, errors.Join(events.ErrPermanent,
			fmt.Errorf("job %s names no project, whose login it runs with", job.JobName))
	}
	r := p.recipe()
	r.Job = recipe.Job{Name: job.JobName, Kind: kind, Project: job.Project, Labels: labels,
		StartTimeoutSeconds: start, DeadlineSeconds: deadline, StopOnStartError: true}
	return r, nil
}

// schemaJobPod lays out the pod of a schema Job: the validation image
// (VALIDATION_IMAGE) under the explicit validation command, with the
// project's own login, invoking the ensure_schema or drop_schema op on
// DBT_TARGET_SCHEMA: one short-lived container that runs one DDL statement
// through the engine adapter and exits. No storage keys, no candidate SQL, no
// table.
func schemaJobPod(op, candidateSchema string) (pod, error) {
	return validationOpPod("schema-job", "the schema Job "+op, []recipe.EnvVar{
		{Name: "DBT_TARGET_SCHEMA", Value: candidateSchema},
		{Name: "VALIDATION_OP", Value: op},
	})
}

// dropPod lays out the pod of a dependents drop: the validation image's
// runner with VALIDATION_OP=drop_dependents, the seed's relation as
// PROD_SCHEMA and TABLE_NAME, the objects as DROP_DEPENDENTS_OBJECTS, the
// relation as NODE_ID and the project's own login.
func dropPod(schema, table string, objects []string) (pod, error) {
	nodeID := schema + "." + table
	return validationOpPod(dropContainer, "the drop of the objects that read "+nodeID, []recipe.EnvVar{
		{Name: "VALIDATION_OP", Value: dropDependentsOp},
		{Name: "PROD_SCHEMA", Value: schema},
		{Name: "TABLE_NAME", Value: table},
		{Name: "DROP_DEPENDENTS_OBJECTS", Value: jsonNames(objects)},
		{Name: "NODE_ID", Value: nodeID},
	})
}

// validationOpPod is the pod of one container, name, of the validation image
// that runs the validation entrypoint with env and the project's own login,
// as the nonroot profile. subject names the pod in an error, which wraps
// events.ErrPermanent when VALIDATION_IMAGE is not configured.
func validationOpPod(name, subject string, env []recipe.EnvVar) (pod, error) {
	image, err := validationImage(subject)
	if err != nil {
		return pod{}, err
	}
	return onlyPod(recipe.Container{
		Name:  name,
		Image: image,
		// The image's default command runs the python-node harness, so the
		// validation entrypoint is named here — the same one every validation
		// pod runs.
		Command: model.ValidationCommand("", ""),
		Env:     env,
		Roles:   []recipe.Role{warehouseRole},
		Profile: recipe.ProfileNonroot,
	}), nil
}
